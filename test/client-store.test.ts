import { describe, expect, test } from "bun:test";
import { Context, DateTime, Effect, Exit, Layer, Option, Schema, Scope } from "effect";
import { AtomRegistry } from "effect/reactivity";
import { TestClock } from "effect/testing";
import { SyncStorage, makeMemoryDisk, memoryStorage, type MemoryDisk } from "../src/client/storage";
import { SyncStore } from "../src/client/store";
import { defineSyncEntity, defineSyncMutation, toMutationInput } from "../src/client/typed";
import {
  ClientId,
  MutationId,
  SyncSeq,
  scopeId,
  type SyncDelta,
  type SyncRecord,
  type SyncScope,
} from "../src/protocol";
import { observe, read, record, registryLayer, runTest } from "./client-harness";

const namespace = { appNamespace: "app", userId: "u-1", schemaVersion: 1 };

const openStore = Effect.fnUntraced(function* (
  disk: MemoryDisk,
  registry = AtomRegistry.make(),
  scope?: Scope.Scope,
) {
  const layer = SyncStore.layer({ persistDelay: "100 millis" }).pipe(
    Layer.provideMerge(memoryStorage({ disk, namespace })),
    Layer.provide(registryLayer(registry)),
  );
  const context =
    scope === undefined ? yield* Layer.build(layer) : yield* Layer.buildWithScope(layer, scope);
  return {
    store: Context.get(context, SyncStore),
    storage: Context.get(context, SyncStorage),
    registry,
  };
});

const s = (id: string) => scopeId("repo", id);

const delta = (
  seq: number,
  entity: string,
  id: string,
  scope: SyncScope,
  value: unknown,
  op: "upsert" | "delete" = "upsert",
): SyncDelta => ({
  seq: SyncSeq.make(seq),
  entity,
  id,
  scope,
  op,
  value,
  ackMutationId: null,
  at: seq,
});

const bootstrap = (syncSeq: number, records: ReadonlyArray<SyncRecord>) => ({
  _tag: "Bootstrap" as const,
  snapshot: { syncSeq: SyncSeq.make(syncSeq), schemaVersion: 1, records, serverTime: 0 },
});

describe("SyncStore", () => {
  test("hydrates cached records and syncSeq before any network connection", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const firstScope = yield* Scope.make();
        const first = yield* openStore(disk, AtomRegistry.make(), firstScope);
        yield* first.store.hydrate;
        yield* first.store.apply(
          bootstrap(5, [record("thread", "t-1", s("zerno"), { title: "Contrast" })]),
        );
        yield* Scope.close(firstScope, Exit.void);

        const second = yield* openStore(disk);
        const status = second.store.statusAtom;
        expect(read(second.registry, status).hydrated).toBe(false);
        yield* second.store.hydrate;
        expect(read(second.registry, status)).toMatchObject({
          hydrated: true,
          syncSeq: 5,
          connection: "connecting",
        });
        expect(read(second.registry, second.store.entityAtom("thread", "t-1"))).toEqual({
          title: "Contrast",
        });
        expect(read(second.registry, second.store.collectionAtom("thread", s("zerno")))).toEqual([
          { title: "Contrast" },
        ]);
      }),
    ));

  test("applies deltas in syncSeq order and ignores stale ones", () =>
    runTest(
      Effect.gen(function* () {
        const { store, registry } = yield* openStore(makeMemoryDisk());
        yield* store.hydrate;
        yield* store.apply(bootstrap(10, [record("thread", "t-1", s("zerno"), "v10")]));
        yield* store.apply({
          _tag: "DeltaBatch",
          syncSeq: SyncSeq.make(12),
          deltas: [
            delta(11, "thread", "t-2", s("zerno"), "new"),
            delta(12, "thread", "t-1", s("zerno"), "v12"),
          ],
        });
        yield* store.apply({
          _tag: "Delta",
          delta: delta(9, "thread", "t-1", s("zerno"), "stale"),
        });
        yield* store.apply({
          _tag: "Delta",
          delta: delta(12, "thread", "t-1", s("zerno"), "dupe"),
        });
        expect(read(registry, store.entityAtom("thread", "t-1"))).toBe("v12");
        expect(read(registry, store.collectionAtom("thread", s("zerno")))).toEqual(["v12", "new"]);
        expect(read(registry, store.statusAtom).syncSeq).toBe(SyncSeq.make(12));

        yield* store.apply({
          _tag: "Delta",
          delta: delta(13, "thread", "t-2", s("zerno"), null, "delete"),
        });
        expect(read(registry, store.entityAtom("thread", "t-2"))).toBeUndefined();
        expect(read(registry, store.collectionAtom("thread", s("zerno")))).toEqual(["v12"]);
      }),
    ));

  test("an older tab can still fill the gap behind a newer tab's replay and live changes", () =>
    runTest(
      Effect.gen(function* () {
        const { store, registry } = yield* openStore(makeMemoryDisk());
        const scope = scopeId("channel", "general");
        yield* store.hydrate;
        yield* store.apply(bootstrap(1, [record("message", "a", scope, "first")]));
        yield* store.apply({ _tag: "DeltaBatch", deltas: [], syncSeq: SyncSeq.make(4) });
        yield* store.apply({
          _tag: "ScopeDeltas",
          scope,
          sinceSeq: SyncSeq.make(3),
          syncSeq: SyncSeq.make(4),
          deltas: [delta(4, "message", "c", scope, "earlier")],
        });
        yield* store.apply({ _tag: "Delta", delta: delta(5, "message", "c", scope, "latest") });
        yield* store.apply({
          _tag: "Delta",
          delta: delta(6, "message", "d", scope, null, "delete"),
        });
        expect(yield* store.scopeSeq(scope)).toBe(SyncSeq.make(1));
        yield* store.apply({
          _tag: "ScopeDeltas",
          scope,
          sinceSeq: SyncSeq.make(1),
          syncSeq: SyncSeq.make(4),
          deltas: [
            delta(2, "message", "b", scope, "missing"),
            delta(3, "message", "d", scope, "deleted"),
            delta(4, "message", "c", scope, "earlier"),
          ],
        });
        const messages = store.collectionAtom("message", scope);
        expect(read(registry, messages)).toEqual(["first", "missing", "latest"]);
        yield* store.apply({
          _tag: "ScopeHydrate",
          scope,
          syncSeq: SyncSeq.make(4),
          records: [
            record("message", "a", scope, "first"),
            record("message", "b", scope, "missing"),
            record("message", "d", scope, "deleted"),
          ],
        });
        expect(read(registry, messages)).toEqual(["first", "missing", "latest"]);
      }),
    ));

  test("the global stream cannot bring back a task already removed by a newer scope snapshot", () =>
    runTest(
      Effect.gen(function* () {
        const { store, registry } = yield* openStore(makeMemoryDisk());
        const scope = scopeId("taskspace", "design");
        yield* store.hydrate;
        yield* store.apply(bootstrap(1, []));
        yield* store.apply({ _tag: "ScopeHydrate", scope, syncSeq: SyncSeq.make(5), records: [] });
        yield* store.apply({ _tag: "Delta", delta: delta(3, "task", "a", scope, "old") });
        expect(read(registry, store.collectionAtom("task", scope))).toEqual([]);
      }),
    ));

  test("moves a record between collections when its scope changes", () =>
    runTest(
      Effect.gen(function* () {
        const { store, registry } = yield* openStore(makeMemoryDisk());
        yield* store.hydrate;
        yield* store.apply(bootstrap(1, [record("thread", "t-1", s("a"), "x")]));
        const a = store.collectionAtom("thread", s("a"));
        const b = store.collectionAtom("thread", s("b"));
        expect(read(registry, a)).toEqual(["x"]);
        expect(read(registry, b)).toEqual([]);
        yield* store.apply({ _tag: "Delta", delta: delta(2, "thread", "t-1", s("b"), "y") });
        expect(read(registry, a)).toEqual([]);
        expect(read(registry, b)).toEqual(["y"]);
      }),
    ));

  test("keeps collection references stable when unrelated records change", () =>
    runTest(
      Effect.gen(function* () {
        const { store, registry } = yield* openStore(makeMemoryDisk());
        yield* store.hydrate;
        yield* store.apply(
          bootstrap(1, [
            record("thread", "t-1", s("a"), "x"),
            record("thread", "t-2", s("b"), "y"),
          ]),
        );
        const a = observe(registry, store.collectionAtom("thread", s("a")));
        const entity = observe(registry, store.entityAtom("thread", "t-1"));
        const before = read(registry, store.collectionAtom("thread", s("a")));
        yield* store.apply({ _tag: "Delta", delta: delta(2, "thread", "t-2", s("b"), "y2") });
        yield* store.apply({ _tag: "Delta", delta: delta(3, "comment", "c-1", s("a"), "z") });
        expect(read(registry, store.collectionAtom("thread", s("a")))).toBe(before);
        expect(a.values).toHaveLength(1);
        expect(entity.values).toHaveLength(1);
        yield* store.apply({ _tag: "Delta", delta: delta(4, "thread", "t-1", s("a"), "x2") });
        expect(a.values).toEqual([["x"], ["x2"]]);
        expect(entity.values).toEqual(["x", "x2"]);
        a.cancel();
        entity.cancel();
      }),
    ));

  test("ScopeHydrate replaces a scope, ScopeEvict drops it from memory and the cache", () =>
    runTest(
      Effect.gen(function* () {
        const { store, storage, registry } = yield* openStore(makeMemoryDisk());
        yield* store.hydrate;
        yield* store.apply(
          bootstrap(5, [
            record("thread", "t-1", s("zerno"), "old"),
            record("thread", "t-2", s("zerno"), "gone"),
            record("project", "p-1", null, "pinned"),
          ]),
        );
        yield* store.apply({
          _tag: "ScopeHydrate",
          scope: s("zerno"),
          syncSeq: SyncSeq.make(3),
          records: [record("thread", "t-9", s("zerno"), "stale snapshot")],
        });
        expect(read(registry, store.collectionAtom("thread", s("zerno")))).toEqual(["old", "gone"]);

        yield* store.apply({
          _tag: "ScopeHydrate",
          scope: s("zerno"),
          syncSeq: SyncSeq.make(6),
          records: [
            record("thread", "t-1", s("zerno"), "fresh"),
            record("thread", "t-3", s("zerno"), "n"),
          ],
        });
        expect(read(registry, store.collectionAtom("thread", s("zerno")))).toEqual(["fresh", "n"]);
        expect(read(registry, store.entityAtom("thread", "t-2"))).toBeUndefined();

        yield* store.flush;
        yield* store.apply({ _tag: "ScopeEvict", scope: s("zerno"), syncSeq: SyncSeq.make(7) });
        expect(read(registry, store.collectionAtom("thread", s("zerno")))).toEqual([]);
        expect(read(registry, store.entityAtom("project", "p-1"))).toBe("pinned");
        yield* store.flush;
        const keys = (yield* storage.loadSnapshot).records.map((stored) => stored.key);
        expect(keys).toEqual(["project\u0000p-1"]);
      }),
    ));

  test("a collection without a scope spans every scope and drops an evicted scope at once", () =>
    runTest(
      Effect.gen(function* () {
        const { store, registry } = yield* openStore(makeMemoryDisk());
        yield* store.hydrate;
        yield* store.apply(
          bootstrap(5, [
            record("project_summary", "alpha", s("alpha"), "Alpha"),
            record("project_summary", "beta", s("beta"), "Beta"),
            record("project_summary", "global", null, "Global"),
            record("thread", "t-1", s("alpha"), "thread"),
          ]),
        );
        const all = observe(registry, store.collectionAtom("project_summary"));
        expect(read(registry, store.collectionAtom("project_summary"))).toEqual([
          "Alpha",
          "Beta",
          "Global",
        ]);
        expect(read(registry, store.collectionAtom("project_summary", null))).toEqual(["Global"]);
        expect(read(registry, store.collectionAtom("project_summary", s("beta")))).toEqual([
          "Beta",
        ]);

        yield* store.apply({
          _tag: "Delta",
          delta: delta(6, "project_summary", "gamma", s("gamma"), "Gamma"),
        });
        yield* store.apply({ _tag: "ScopeEvict", scope: s("alpha"), syncSeq: SyncSeq.make(7) });

        expect(all.values).toEqual([
          ["Alpha", "Beta", "Global"],
          ["Alpha", "Beta", "Gamma", "Global"],
          ["Beta", "Gamma", "Global"],
        ]);
        expect(read(registry, store.collectionAtom("thread"))).toEqual([]);
        all.cancel();
      }),
    ));

  test("Reset replaces every record and may lower syncSeq", () =>
    runTest(
      Effect.gen(function* () {
        const { store, storage, registry } = yield* openStore(makeMemoryDisk());
        yield* store.hydrate;
        yield* store.apply(
          bootstrap(50, [
            record("thread", "t-1", s("zerno"), "a"),
            record("thread", "t-2", s("zerno"), "b"),
          ]),
        );
        yield* store.flush;
        yield* store.apply({
          _tag: "Reset",
          reason: "compacted",
          snapshot: {
            syncSeq: SyncSeq.make(7),
            schemaVersion: 1,
            records: [record("thread", "t-3", s("zerno"), "c")],
            serverTime: 0,
          },
        });
        expect(read(registry, store.collectionAtom("thread", s("zerno")))).toEqual(["c"]);
        expect(read(registry, store.statusAtom).syncSeq).toBe(SyncSeq.make(7));
        yield* store.flush;
        expect((yield* storage.loadSnapshot).records.map((stored) => stored.value)).toEqual(["c"]);
        expect(Option.map((yield* storage.loadSnapshot).meta, (meta) => meta.syncSeq)).toEqual(
          Option.some(SyncSeq.make(7)),
        );

        yield* store.apply(bootstrap(3, [record("thread", "t-1", s("zerno"), "older bootstrap")]));
        expect(read(registry, store.collectionAtom("thread", s("zerno")))).toEqual(["c"]);
      }),
    ));

  test("batches persistence behind the throttle delay", () =>
    runTest(
      Effect.gen(function* () {
        const { store, storage } = yield* openStore(makeMemoryDisk());
        yield* store.hydrate;
        yield* store.apply(bootstrap(1, [record("thread", "t-1", s("zerno"), "a")]));
        yield* store.apply({ _tag: "Delta", delta: delta(2, "thread", "t-2", s("zerno"), "b") });
        yield* Effect.yieldNow;
        expect((yield* storage.loadSnapshot).records).toEqual([]);
        yield* TestClock.adjust("100 millis");
        expect(
          (yield* storage.loadSnapshot).records.map((stored) => stored.value).toSorted(),
        ).toEqual(["a", "b"]);
      }),
    ));

  test("a delta acknowledging a mutation removes its overlay in the same update", () =>
    runTest(
      Effect.gen(function* () {
        const { store, registry } = yield* openStore(makeMemoryDisk());
        yield* store.hydrate;
        yield* store.apply(bootstrap(1, []));
        const collection = observe(registry, store.collectionAtom("thread", s("zerno")));
        const mutationId = MutationId.make("m-1");
        yield* store.enqueue({
          envelope: {
            mutationId,
            clientId: ClientId.make("c-1"),
            kind: "thread.create",
            payload: null,
            createdAt: 0,
          },
          patches: [
            { _tag: "Upsert", entity: "thread", id: "t-1", scope: s("zerno"), value: "draft" },
          ],
        });
        yield* store.apply({
          _tag: "Delta",
          delta: { ...delta(2, "thread", "t-1", s("zerno"), "draft"), ackMutationId: mutationId },
        });
        expect(collection.values).toEqual([[], ["draft"]]);
        expect(read(registry, store.statusAtom).pendingMutations).toBe(0);
        collection.cancel();
      }),
    ));

  test("Merge optimistic patch preserves concurrent server field updates, ignores missing records, and drops on ScopeEvict", () =>
    runTest(
      Effect.gen(function* () {
        const { store, storage, registry } = yield* openStore(makeMemoryDisk());
        yield* store.hydrate;
        yield* store.apply(
          bootstrap(1, [
            record("thread", "t-1", s("zerno"), {
              title: "Original",
              pinned: false,
              unread: 0,
              updatedAt: "1970-01-01T00:00:00.000Z",
            }),
            record("thread", "t-other", s("other"), { title: "Keep", pinned: false }),
          ]),
        );

        const ThreadEntity = defineSyncEntity({
          kind: "thread",
          schema: Schema.Struct({
            title: Schema.String,
            pinned: Schema.Boolean,
            unread: Schema.Number,
            updatedAt: Schema.DateTimeUtcFromString,
          }),
        });
        const mergePatch = yield* ThreadEntity.merge("t-1", {
          pinned: true,
          updatedAt: DateTime.makeUnsafe(5_000),
        }).toPatch;
        const missingPatch = yield* ThreadEntity.merge("t-missing", { title: "Ghost" }).toPatch;
        const scopedPatch = yield* ThreadEntity.merge("t-scoped", { title: "Moved" }, s("zerno"))
          .toPatch;

        yield* store.enqueue({
          envelope: {
            mutationId: MutationId.make("m-merge"),
            clientId: ClientId.make("c-1"),
            kind: "thread.pin",
            payload: { id: "t-1", pinned: true },
            createdAt: 10,
          },
          patches: [mergePatch, missingPatch],
        });
        yield* store.enqueue({
          envelope: {
            mutationId: MutationId.make("m-scoped"),
            clientId: ClientId.make("c-1"),
            kind: "thread.rename",
            payload: { id: "t-scoped" },
            createdAt: 11,
          },
          patches: [scopedPatch],
        });
        yield* store.enqueue({
          envelope: {
            mutationId: MutationId.make("m-other"),
            clientId: ClientId.make("c-1"),
            kind: "thread.pin",
            payload: { id: "t-other", pinned: true },
            createdAt: 12,
          },
          patches: [{ _tag: "Merge", entity: "thread", id: "t-other", fields: { pinned: true } }],
        });

        expect(read(registry, store.entityAtom("thread", "t-1"))).toEqual({
          title: "Original",
          pinned: true,
          unread: 0,
          updatedAt: "1970-01-01T00:00:05.000Z",
        });
        expect(read(registry, store.entityAtom("thread", "t-missing"))).toBeUndefined();

        yield* store.apply({
          _tag: "Delta",
          delta: delta(2, "thread", "t-1", s("zerno"), {
            title: "Renamed on server",
            pinned: false,
            unread: 3,
            updatedAt: "1970-01-01T00:00:02.000Z",
          }),
        });
        expect(read(registry, store.entityAtom("thread", "t-1"))).toEqual({
          title: "Renamed on server",
          pinned: true,
          unread: 3,
          updatedAt: "1970-01-01T00:00:05.000Z",
        });

        yield* store.apply({ _tag: "ScopeEvict", scope: s("zerno"), syncSeq: SyncSeq.make(3) });
        expect(read(registry, store.entityAtom("thread", "t-1"))).toBeUndefined();
        expect(read(registry, store.entityAtom("thread", "t-other"))).toEqual({
          title: "Keep",
          pinned: true,
        });
        expect((yield* store.entries).map((entry) => entry.mutation.envelope.mutationId)).toEqual([
          MutationId.make("m-other"),
        ]);
        yield* store.flush;
        const rows = (yield* storage.loadSnapshot).outbox;
        expect(
          rows.filter((row) => row.state._tag !== "Settled").map((row) => row.mutationId),
        ).toEqual([MutationId.make("m-other")]);
      }),
    ));

  test("ScopeEvict evicts persisted repo-scoped mutations even when they have no optimistic patches", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const first = yield* openStore(disk);
        yield* first.store.hydrate;
        yield* first.store.apply(bootstrap(1, []));

        const MoveCards = defineSyncMutation({
          kind: "MoveCards",
          payload: Schema.Struct({ projectId: Schema.String }),
          scope: ({ projectId }) => s(projectId),
        });
        const EditTokens = defineSyncMutation({
          kind: "EditTokens",
          payload: Schema.Struct({ projectId: Schema.String }),
          scope: ({ projectId }) => s(projectId),
        });
        const moveMutationId = MutationId.make("m-move-cards");
        const tokenMutationId = MutationId.make("m-other-tokens");
        const moveInput = yield* toMutationInput(MoveCards, { projectId: "zerno" }, moveMutationId);
        const tokenInput = yield* toMutationInput(
          EditTokens,
          { projectId: "other" },
          tokenMutationId,
        );

        yield* first.store.enqueue({
          envelope: {
            mutationId: moveInput.mutationId ?? moveMutationId,
            clientId: ClientId.make("c-1"),
            kind: moveInput.kind,
            payload: moveInput.payload,
            createdAt: 10,
          },
          patches: moveInput.patches,
          ...(moveInput.scope === undefined ? {} : { scope: moveInput.scope }),
        });
        yield* first.store.enqueue({
          envelope: {
            mutationId: tokenInput.mutationId ?? tokenMutationId,
            clientId: ClientId.make("c-1"),
            kind: tokenInput.kind,
            payload: tokenInput.payload,
            createdAt: 11,
          },
          patches: tokenInput.patches,
          ...(tokenInput.scope === undefined ? {} : { scope: tokenInput.scope }),
        });
        yield* first.store.flush;

        const reloaded = yield* openStore(disk);
        yield* reloaded.store.hydrate;
        expect(
          (yield* reloaded.store.entries).map((entry) => [
            entry.mutation.envelope.mutationId,
            entry.mutation.scope,
          ]),
        ).toEqual([
          [MutationId.make("m-move-cards"), s("zerno")],
          [MutationId.make("m-other-tokens"), s("other")],
        ]);

        yield* reloaded.store.apply({
          _tag: "ScopeEvict",
          scope: s("zerno"),
          syncSeq: SyncSeq.make(2),
        });
        expect((yield* reloaded.store.entries).map((e) => e.mutation.envelope.mutationId)).toEqual([
          MutationId.make("m-other-tokens"),
        ]);
        yield* reloaded.store.flush;
        expect(
          (yield* reloaded.storage.loadSnapshot).outbox
            .filter((entry) => entry.state._tag === "Queued")
            .map((entry) => entry.mutationId),
        ).toEqual([MutationId.make("m-other-tokens")]);
      }),
    ));
});
