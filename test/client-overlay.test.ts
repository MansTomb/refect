import { describe, expect, test } from "bun:test";
import { Context, Effect, Exit, Layer, Schema, Scope } from "effect";
import { Atom, AtomRegistry } from "effect/reactivity";
import { TestClock } from "effect/testing";
import { MemorySyncServer } from "../src/client/memory-server";
import { entityRef } from "../src/client/model";
import { ScopeId, SyncSeq } from "../src/protocol";
import { SyncClient } from "../src/client/runtime";
import { defaultLandingTtl } from "../src/client/store";
import { makeMemoryDisk, type MemoryDisk } from "../src/client/storage";
import { defineSyncEntity, defineSyncMutation } from "../src/client/typed";
import { eventually, read, registryLayer, runTest } from "./client-harness";

const ZERNO = ScopeId.make("zerno");

const Note = defineSyncEntity({
  kind: "note",
  schema: Schema.Struct({ id: Schema.String, title: Schema.String }),
});
type Note = typeof Note.schema.Type;

const AddNote = defineSyncMutation({
  kind: "note.add",
  payload: Schema.Struct({ id: Schema.String, title: Schema.String }),
  scope: () => ZERNO,
  creates: ({ id }) => [entityRef("note", id)],
  optimistic: (note) => [Note.upsert(note.id, ZERNO, note)],
});

const RenameNote = defineSyncMutation({
  kind: "note.rename",
  payload: Schema.Struct({ id: Schema.String, title: Schema.String }),
  scope: () => ZERNO,
  dependsOn: ({ id }) => [entityRef("note", id)],
  optimistic: ({ id, title }) => [Note.merge(id, { title })],
});

const RemoveNote = defineSyncMutation({
  kind: "note.remove",
  payload: Schema.Struct({ id: Schema.String }),
  scope: () => ZERNO,
  dependsOn: ({ id }) => [entityRef("note", id)],
  optimistic: ({ id }) => [Note.delete(id)],
});

const ReplaceNote = defineSyncMutation({
  kind: "note.replace",
  payload: Schema.Struct({ id: Schema.String, title: Schema.String }),
  scope: () => ZERNO,
  dependsOn: ({ id }) => [entityRef("note", id)],
  optimistic: (note) => [Note.upsert(note.id, ZERNO, note)],
});

const RetitleFromBoard = defineSyncMutation({
  kind: "note.retitle-from-board",
  payload: Schema.Struct({ id: Schema.String, title: Schema.String, board: Schema.String }),
  scope: () => ZERNO,
  dependsOn: ({ board }) => [entityRef("board", board)],
  optimistic: ({ id, title }) => [Note.merge(id, { title })],
});

const openClient = Effect.fnUntraced(function* (
  server: MemorySyncServer["Service"],
  options: { readonly disk?: MemoryDisk; readonly scope?: Scope.Scope } = {},
) {
  const registry = AtomRegistry.make();
  const layer = SyncClient.layerMemory({
    server,
    disk: options.disk ?? makeMemoryDisk(),
    initialScopes: Effect.succeed([ZERNO]),
  }).pipe(Layer.provide(registryLayer(registry)));
  const client = Context.get(
    options.scope === undefined
      ? yield* Layer.build(layer)
      : yield* Layer.buildWithScope(layer, options.scope),
    SyncClient,
  );
  yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));
  return { client, registry };
});

const titles = (notes: ReadonlyArray<Note>) => notes.map(({ id, title }) => `${id}:${title}`);

describe("read-your-writes overlay", () => {
  test("pending Upsert, Merge and Delete apply to an external collection, including records the store never held", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client, registry } = yield* openClient(server);
        const source = Atom.make<ReadonlyArray<Note>>([
          { id: "n-1", title: "Server" },
          { id: "n-2", title: "Doomed" },
        ]);
        const overlaid = client.overlayCollection(Note, ZERNO, source);

        yield* client.mutateTyped(RenameNote, { id: "n-1", title: "Mine" });
        yield* client.mutateTyped(RemoveNote, { id: "n-2" });
        yield* client.mutateTyped(AddNote, { id: "n-3", title: "New" });
        yield* server.nextMutation;

        expect(titles(read(registry, overlaid))).toEqual(["n-1:Mine", "n-3:New"]);
        expect(read(registry, client.collectionAtom("note", ZERNO))).toEqual([
          { id: "n-3", title: "New" },
        ]);
        const pending = read(registry, client.pendingIds("note", ZERNO));
        expect(pending.get("n-1")?._tag).toBe("PendingUpdate");
        expect(pending.get("n-2")?._tag).toBe("PendingDelete");
        expect(pending.get("n-3")?._tag).toBe("PendingCreate");
        expect(read(registry, client.entitySyncState("note", "n-1"))).toEqual({
          _tag: "PendingUpdate",
          phase: "sending",
        });

        registry.set(source, [{ id: "n-1", title: "Server again" }]);
        expect(titles(read(registry, overlaid))).toEqual(["n-1:Mine", "n-3:New"]);
      }),
    ));

  test("a created record's applied upsert retires once the source has its id, even when the view already held it", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client, registry } = yield* openClient(server);
        const source = Atom.make<ReadonlyArray<Note>>([{ id: "n-1", title: "Mine" }]);
        const overlaid = client.overlayCollection(Note, ZERNO, source);
        const view = () => titles(read(registry, overlaid));

        const added = yield* client.mutateTyped(AddNote, { id: "n-1", title: "Mine" });
        expect(view()).toEqual(["n-1:Mine"]);
        const request = yield* server.nextMutation;
        yield* request.respond({
          _tag: "Applied",
          mutationId: added.mutationId,
          syncSeq: SyncSeq.make(0),
        });
        yield* eventually(Effect.map(client.pending, (pending) => pending.length === 0));
        registry.set(source, []);
        expect(view()).toEqual(["n-1:Mine"]);

        registry.set(source, [{ id: "n-1", title: "Numbered by the server" }]);
        expect(view()).toEqual(["n-1:Numbered by the server"]);
      }),
    ));

  test("an applied write survives a reload as a landing patch, is never resent, and retires on observation or expiry", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const disk = makeMemoryDisk();
        const firstTab = yield* Scope.make();
        const first = yield* openClient(server, { disk, scope: firstTab });
        const applied = [];
        for (const id of ["n-1", "n-2"]) {
          const added = yield* first.client.mutateTyped(AddNote, { id, title: "Mine" });
          const request = yield* server.nextMutation;
          yield* request.respond({
            _tag: "Applied",
            mutationId: added.mutationId,
            syncSeq: SyncSeq.make(0),
          });
          applied.push(added.mutationId);
        }
        yield* eventually(Effect.map(first.client.pending, (pending) => pending.length === 0));
        yield* Scope.close(firstTab, Exit.void);

        const second = yield* openClient(server, { disk });
        const source = Atom.make<ReadonlyArray<Note>>([]);
        const overlaid = second.client.overlayCollection(Note, ZERNO, source);
        const view = () => titles(read(second.registry, overlaid));
        expect(view()).toEqual(["n-1:Mine", "n-2:Mine"]);
        expect(yield* second.client.pending).toEqual([]);

        second.registry.set(source, [{ id: "n-1", title: "Mine" }]);
        expect(view()).toEqual(["n-1:Mine", "n-2:Mine"]);
        second.registry.set(source, []);
        expect(view()).toEqual(["n-2:Mine"]);

        yield* TestClock.adjust(defaultLandingTtl);
        expect(view()).toEqual([]);
        yield* second.client.flush;
        expect(
          Array.from(disk.databases.values()).flatMap((database) =>
            Array.from(database.outbox.keys()),
          ),
        ).toEqual([]);
        expect((yield* server.received).map(({ mutationId }) => mutationId)).toEqual(applied);
      }),
    ));

  test("an applied upsert of a record the view already had stays until the view shows its values", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.seed([
          { entity: "note", id: "n-1", scope: ZERNO, value: { id: "n-1", title: "Server" } },
        ]);
        yield* server.holdMutations;
        const { client, registry } = yield* openClient(server);
        const source = Atom.make<ReadonlyArray<Note>>([{ id: "n-1", title: "Server" }]);
        const overlaid = client.overlayCollection(Note, ZERNO, source);
        const view = () => titles(read(registry, overlaid));

        const replaced = yield* client.mutateTyped(ReplaceNote, { id: "n-1", title: "Mine" });
        yield* server.nextMutation.pipe(
          Effect.flatMap((request) =>
            request.respond({
              _tag: "Applied",
              mutationId: replaced.mutationId,
              syncSeq: SyncSeq.make(0),
            }),
          ),
        );
        yield* eventually(Effect.map(client.pending, (pending) => pending.length === 0));
        expect(view()).toEqual(["n-1:Mine"]);

        registry.set(source, [{ id: "n-1", title: "Mine" }]);
        expect(view()).toEqual(["n-1:Mine"]);
        registry.set(source, [{ id: "n-1", title: "Edited by a teammate" }]);
        expect(view()).toEqual(["n-1:Edited by a teammate"]);
      }),
    ));

  test("a scope eviction takes a just-applied record off an external view at once", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client, registry } = yield* openClient(server);
        const source = Atom.make<ReadonlyArray<Note>>([]);
        const overlaid = client.overlayCollection(Note, ZERNO, source);

        const added = yield* client.mutateTyped(AddNote, { id: "n-1", title: "Mine" });
        const request = yield* server.nextMutation;
        const delta = yield* server.upsert(
          { entity: "note", id: "n-1", scope: ZERNO, value: { id: "n-1", title: "Mine" } },
          { ackMutationId: added.mutationId },
        );
        yield* request.respond({
          _tag: "Applied",
          mutationId: added.mutationId,
          syncSeq: delta.seq,
        });
        yield* eventually(Effect.map(client.pending, (pending) => pending.length === 0));
        expect(titles(read(registry, overlaid))).toEqual(["n-1:Mine"]);

        yield* server.send({ _tag: "ScopeEvict", scope: ZERNO, syncSeq: yield* server.syncSeq });
        yield* eventually(
          Effect.sync(() => read(registry, client.collectionAtom("note", ZERNO)).length === 0),
        );
        expect(titles(read(registry, overlaid))).toEqual([]);
      }),
    ));

  test("an older applied write never masks a newer one the source already shows", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.seed([
          { entity: "note", id: "n-1", scope: ZERNO, value: { id: "n-1", title: "Server" } },
        ]);
        yield* server.holdMutations;
        const { client, registry } = yield* openClient(server);
        const source = Atom.make<ReadonlyArray<Note>>([{ id: "n-1", title: "Server" }]);
        const overlaid = client.overlayCollection(Note, ZERNO, source);
        const view = () => titles(read(registry, overlaid));

        for (const title of ["Older", "Newer"]) {
          const renamed = yield* client.mutateTyped(RenameNote, { id: "n-1", title });
          const request = yield* server.nextMutation;
          const delta = yield* server.upsert(
            { entity: "note", id: "n-1", scope: ZERNO, value: { id: "n-1", title } },
            { ackMutationId: renamed.mutationId },
          );
          yield* request.respond({
            _tag: "Applied",
            mutationId: renamed.mutationId,
            syncSeq: delta.seq,
          });
          yield* eventually(Effect.map(client.pending, (pending) => pending.length === 0));
        }
        expect(view()).toEqual(["n-1:Newer"]);

        registry.set(source, [{ id: "n-1", title: "Newer" }]);
        expect(view()).toEqual(["n-1:Newer"]);
      }),
    ));

  test("writes applied out of their queue order show the server's last word until the stream delivers it", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.seed([
          { entity: "note", id: "n-1", scope: ZERNO, value: { id: "n-1", title: "Server" } },
        ]);
        yield* server.holdMutations;
        const { client, registry } = yield* openClient(server);
        const source = Atom.make<ReadonlyArray<Note>>([{ id: "n-1", title: "Server" }]);
        const overlaid = client.overlayCollection(Note, ZERNO, source);

        const queuedFirst = yield* client.mutateTyped(RetitleFromBoard, {
          id: "n-1",
          title: "Queued first, applied last",
          board: "b-1",
        });
        const queuedSecond = yield* client.mutateTyped(RetitleFromBoard, {
          id: "n-1",
          title: "Queued second, applied first",
          board: "b-2",
        });
        const requests = [yield* server.nextMutation, yield* server.nextMutation];
        const seen = yield* server.syncSeq;
        const answer = (mutationId: typeof queuedFirst.mutationId, syncSeq: number) =>
          Effect.forEach(
            requests.filter((request) => request.envelope.mutationId === mutationId),
            (request) =>
              request.respond({ _tag: "Applied", mutationId, syncSeq: SyncSeq.make(syncSeq) }),
            { discard: true },
          );
        yield* answer(queuedSecond.mutationId, seen + 1);
        yield* answer(queuedFirst.mutationId, seen + 2);
        expect((yield* queuedFirst.settled)._tag).toBe("Applied");
        expect((yield* queuedSecond.settled)._tag).toBe("Applied");

        expect(read(registry, client.entityAtom("note", "n-1"))).toEqual({
          id: "n-1",
          title: "Queued first, applied last",
        });
        expect(titles(read(registry, overlaid))).toEqual(["n-1:Queued first, applied last"]);
      }),
    ));

  test("an applied write the stream has not delivered stays on screen across a reload long after the landing window", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.seed([
          { entity: "note", id: "n-1", scope: ZERNO, value: { id: "n-1", title: "Server" } },
        ]);
        yield* server.holdMutations;
        const disk = makeMemoryDisk();
        const firstTab = yield* Scope.make();
        const first = yield* openClient(server, { disk, scope: firstTab });
        const renamed = yield* first.client.mutateTyped(RenameNote, { id: "n-1", title: "Mine" });
        const request = yield* server.nextMutation;
        yield* request.respond({
          _tag: "Applied",
          mutationId: renamed.mutationId,
          syncSeq: SyncSeq.make((yield* server.syncSeq) + 1),
        });
        expect((yield* renamed.settled)._tag).toBe("Applied");
        yield* TestClock.adjust("5 minutes");
        yield* Scope.close(firstTab, Exit.void);

        const second = yield* openClient(server, { disk });
        expect(read(second.registry, second.client.entityAtom("note", "n-1"))).toEqual({
          id: "n-1",
          title: "Mine",
        });
        expect((yield* server.received).map((envelope) => envelope.mutationId)).toEqual([
          renamed.mutationId,
        ]);
      }),
    ));

  test("an applied write stays on an external view until the view observes it, and never returns after", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client, registry } = yield* openClient(server);
        const source = Atom.make<ReadonlyArray<Note>>([]);
        const overlaid = client.overlayCollection(Note, ZERNO, source);
        const view = () => titles(read(registry, overlaid));

        const added = yield* client.mutateTyped(AddNote, { id: "n-1", title: "Mine" });
        const request = yield* server.nextMutation;
        const delta = yield* server.upsert(
          { entity: "note", id: "n-1", scope: ZERNO, value: { id: "n-1", title: "Mine" } },
          { ackMutationId: added.mutationId },
        );
        yield* request.respond({
          _tag: "Applied",
          mutationId: added.mutationId,
          syncSeq: delta.seq,
        });
        expect((yield* added.settled)._tag).toBe("Applied");
        yield* eventually(Effect.map(client.pending, (pending) => pending.length === 0));
        expect(read(registry, client.entitySyncState("note", "n-1"))).toEqual({ _tag: "Synced" });

        expect(view()).toEqual(["n-1:Mine"]);
        yield* TestClock.adjust("10 seconds");
        expect(view()).toEqual(["n-1:Mine"]);

        registry.set(source, [{ id: "n-1", title: "Edited by a teammate" }]);
        expect(view()).toEqual(["n-1:Edited by a teammate"]);
        registry.set(source, []);
        expect(view()).toEqual([]);

        const unseen = yield* client.mutateTyped(AddNote, { id: "n-2", title: "Unseen" });
        const second = yield* server.nextMutation;
        const secondDelta = yield* server.upsert(
          { entity: "note", id: "n-2", scope: ZERNO, value: { id: "n-2", title: "Unseen" } },
          { ackMutationId: unseen.mutationId },
        );
        yield* second.respond({
          _tag: "Applied",
          mutationId: unseen.mutationId,
          syncSeq: secondDelta.seq,
        });
        yield* eventually(Effect.map(client.pending, (pending) => pending.length === 0));
        expect(view()).toEqual(["n-2:Unseen"]);
        yield* TestClock.adjust(defaultLandingTtl);
        expect(view()).toEqual([]);
      }),
    ));
});
