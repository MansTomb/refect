import { describe, expect, test } from "bun:test";
import {
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Option,
  Queue,
  Ref,
  Schedule,
  Schema,
  Scope,
  Stream,
} from "effect";
import { AtomRegistry } from "effect/reactivity";
import { TestClock } from "effect/testing";
import { MemorySyncServer } from "../src/client/memory-server";
import { SyncClient } from "../src/client/runtime";
import { defineSyncEntity, defineSyncMutation } from "../src/client/typed";
import {
  SyncStorage,
  makeMemoryDisk,
  makeSyncStorage,
  memoryDriver,
  memoryStorage,
  type MemoryDisk,
} from "../src/client/storage";
import { PeerChannel, SyncTransport, defaultAnswerDeadline } from "../src/client/transport";
import {
  SyncStorageError,
  SyncTransportError,
  recordKey,
  type MutationRejection,
} from "../src/client/model";
import { defaultMemoryNamespace } from "../src/client/runtime";
import { ClientId, MutationId, ScopeId, SyncSeq, scopeId, type SyncPacket } from "../src/protocol";
import { eventually, observe, read, registryLayer, runTest } from "./client-harness";

const ZERNO = scopeId("repo", "zerno");
const OTHER = scopeId("repo", "other");
const PROJ_A = scopeId("repo", "proj-a");
const PROJ_B = scopeId("repo", "proj-b");
const SCOPE_A = scopeId("repo", "scope-a");
const SCOPE_B = scopeId("repo", "scope-b");

const openClient = Effect.fnUntraced(function* (options: {
  readonly server: MemorySyncServer["Service"];
  readonly disk?: MemoryDisk;
  readonly scope?: Scope.Scope;
  readonly retrySchedule?: Schedule.Schedule<unknown, SyncTransportError>;
}) {
  const registry = AtomRegistry.make();
  const layer = SyncClient.layerMemory({
    server: options.server,
    disk: options.disk ?? makeMemoryDisk(),
    initialScopes: Effect.succeed([ZERNO]),
    ...(options.retrySchedule === undefined ? {} : { retrySchedule: options.retrySchedule }),
  }).pipe(Layer.provide(registryLayer(registry)));
  const context =
    options.scope === undefined
      ? yield* Layer.build(layer)
      : yield* Layer.buildWithScope(layer, options.scope);
  const client = Context.get(context, SyncClient);
  yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));
  return { client, registry };
});

const collectRejections = Effect.fnUntraced(function* (client: SyncClient["Service"]) {
  const rollbacks = yield* Queue.unbounded<MutationRejection>();
  yield* Effect.forkScoped(
    Stream.runForEach(client.rejections, (rollback) => Queue.offer(rollbacks, rollback)),
  );
  return rollbacks;
});

const openRows = (disk: MemoryDisk) =>
  Array.from(disk.databases.values()).flatMap((database) =>
    Array.from(database.outbox.values()).filter((entry) => entry.state._tag !== "Settled"),
  );

const renameThread = (id: string, title: string, mutationId?: string) => ({
  kind: "thread.rename",
  payload: { id, title },
  patches: [{ _tag: "Upsert" as const, entity: "thread", id, scope: ZERNO, value: { title } }],
  ...(mutationId === undefined ? {} : { mutationId: MutationId.make(mutationId) }),
});

describe("MutationOutbox", () => {
  test("overlays optimistic upserts and deletes on top of server state", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.seed([
          { entity: "thread", id: "t-1", scope: ZERNO, value: { title: "Server" } },
          { entity: "thread", id: "t-2", scope: ZERNO, value: { title: "Doomed" } },
        ]);
        yield* server.holdMutations;
        const { client, registry } = yield* openClient({ server });

        yield* client.mutate(renameThread("t-1", "Optimistic"));
        yield* client.mutate({
          kind: "thread.delete",
          payload: { id: "t-2" },
          patches: [{ _tag: "Delete", entity: "thread", id: "t-2" }],
        });
        expect(read(registry, client.entityAtom("thread", "t-1"))).toEqual({ title: "Optimistic" });
        expect(read(registry, client.entityAtom("thread", "t-2"))).toBeUndefined();
        expect(read(registry, client.collectionAtom("thread", ZERNO))).toEqual([
          { title: "Optimistic" },
        ]);
        expect(read(registry, client.statusAtom).pendingMutations).toBe(2);
      }),
    ));

  test("stacks several mutations on one entity in FIFO order and unwinds on rejection", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.seed([{ entity: "thread", id: "t-1", scope: ZERNO, value: { title: "S" } }]);
        yield* server.holdMutations;
        const { client, registry } = yield* openClient({ server });
        const rollbacks = yield* collectRejections(client);

        yield* client.mutate(renameThread("t-1", "A", "m-a"));
        yield* client.mutate(renameThread("t-1", "B", "m-b"));
        const entity = client.entityAtom("thread", "t-1");
        expect(read(registry, entity)).toEqual({ title: "B" });

        const first = yield* server.nextMutation;
        expect(first.envelope.mutationId).toBe(MutationId.make("m-a"));
        yield* first.respond({
          _tag: "Rejected",
          mutationId: first.envelope.mutationId,
          code: "conflict",
          message: "Renamed elsewhere",
        });
        expect(yield* Queue.take(rollbacks)).toMatchObject({
          mutationId: "m-a",
          kind: "thread.rename",
          code: "conflict",
        });
        expect(read(registry, entity)).toEqual({ title: "B" });

        const second = yield* server.nextMutation;
        yield* second.respond({
          _tag: "Rejected",
          mutationId: second.envelope.mutationId,
          code: "denied",
          message: "No access",
        });
        expect((yield* Queue.take(rollbacks)).mutationId).toBe(MutationId.make("m-b"));
        expect(read(registry, entity)).toEqual({ title: "S" });
        expect(read(registry, client.statusAtom).pendingMutations).toBe(0);
      }),
    ));

  test("an acknowledging delta replaces the optimistic item with no flicker or duplicate", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.handleMutations((envelope) =>
          server
            .upsert(
              { entity: "thread", id: "t-new", scope: ZERNO, value: { title: "Created" } },
              { ackMutationId: envelope.mutationId },
            )
            .pipe(
              Effect.map((delta) => ({
                _tag: "Applied" as const,
                mutationId: envelope.mutationId,
                syncSeq: delta.seq,
              })),
            ),
        );
        const { client, registry } = yield* openClient({ server });
        const collection = observe(registry, client.collectionAtom("thread", ZERNO));

        yield* client.mutate(renameThread("t-new", "Created"));
        yield* eventually(Effect.map(client.status, (status) => status.pendingMutations === 0));

        expect(collection.values[0]).toEqual([]);
        for (const snapshot of collection.values.slice(1)) {
          expect(snapshot).toEqual([{ title: "Created" }]);
        }
        expect(read(registry, client.collectionAtom("thread", ZERNO))).toHaveLength(1);
        collection.cancel();
      }),
    ));

  test("an Applied outcome that outruns its delta keeps the overlay until the delta lands", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client, registry } = yield* openClient({ server });
        const entity = observe(registry, client.entityAtom("thread", "t-1"));

        yield* client.mutate(renameThread("t-1", "Mine", "m-1"));
        const request = yield* server.nextMutation;
        const futureSeq = SyncSeq.make((yield* server.syncSeq) + 1);
        yield* request.respond({
          _tag: "Applied",
          mutationId: request.envelope.mutationId,
          syncSeq: futureSeq,
        });
        yield* eventually(Effect.map(client.pending, (pending) => pending.length === 1));
        expect(read(registry, client.entityAtom("thread", "t-1"))).toEqual({ title: "Mine" });

        yield* server.upsert({
          entity: "thread",
          id: "t-1",
          scope: ZERNO,
          value: { title: "Mine" },
        });
        yield* eventually(Effect.map(client.status, (status) => status.pendingMutations === 0));
        expect(entity.values.map((value) => (value === undefined ? "none" : "titled"))).toEqual([
          "none",
          "titled",
          "titled",
        ]);
        entity.cancel();
      }),
    ));

  test("keeps unacknowledged mutations across a reload and resends them", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const disk = makeMemoryDisk();
        yield* server.holdMutations;
        const firstTab = yield* Scope.make();
        const first = yield* openClient({ server, disk, scope: firstTab });
        const { mutationId } = yield* first.client.mutate(renameThread("t-1", "Survives"));
        yield* server.nextMutation;
        yield* Scope.close(firstTab, Exit.void);

        yield* server.handleMutations((envelope) =>
          server
            .upsert(
              { entity: "thread", id: "t-1", scope: ZERNO, value: { title: "Survives" } },
              { ackMutationId: envelope.mutationId },
            )
            .pipe(
              Effect.map((delta) => ({
                _tag: "Applied" as const,
                mutationId: envelope.mutationId,
                syncSeq: delta.seq,
              })),
            ),
        );
        const second = yield* openClient({ server, disk });
        expect(read(second.registry, second.client.entityAtom("thread", "t-1"))).toEqual({
          title: "Survives",
        });
        yield* eventually(
          Effect.map(second.client.status, (status) => status.pendingMutations === 0),
        );
        const received = (yield* server.received).map((envelope) => envelope.mutationId);
        expect(received).toEqual([mutationId, mutationId]);
        expect(read(second.registry, second.client.entityAtom("thread", "t-1"))).toEqual({
          title: "Survives",
        });
      }),
    ));

  test("a write the stream acknowledged while its answer was lost never returns to the outbox after a reload", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const disk = makeMemoryDisk();
        yield* server.seed([{ entity: "thread", id: "t-1", scope: ZERNO, value: { title: "" } }]);
        yield* server.holdMutations;
        const firstTab = yield* Scope.make();
        const first = yield* openClient({ server, disk, scope: firstTab });
        const { mutationId } = yield* first.client.mutate(renameThread("t-1", "Saved"));
        yield* server.nextMutation;
        yield* Scope.close(firstTab, Exit.void);
        yield* server.upsert(
          { entity: "thread", id: "t-1", scope: ZERNO, value: { title: "Saved" } },
          { ackMutationId: mutationId },
        );

        const { client: second } = yield* openClient({ server, disk });
        yield* eventually(Effect.map(second.status, (status) => status.pendingMutations === 0));
        yield* TestClock.adjust("1 second");

        expect((yield* second.pending).map((mutation) => mutation.envelope.mutationId)).toEqual([]);
        expect((yield* server.received).map((envelope) => envelope.mutationId)).toEqual([
          mutationId,
        ]);
        expect(openRows(disk).map((entry) => entry.mutationId)).toEqual([]);
      }),
    ));

  test("retries with backoff while offline and never drops the mutation", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const { client } = yield* openClient({ server });
        yield* server.setOnline(false);
        yield* client.mutate(renameThread("t-1", "Offline edit"));
        yield* TestClock.adjust("10 seconds");
        expect(yield* server.received).toEqual([]);
        expect((yield* client.pending).length).toBe(1);
        expect((yield* client.status).connection).toBe("offline");

        yield* server.setOnline(true);
        yield* eventually(
          Effect.map(
            client.status,
            (status) => status.pendingMutations === 0 && status.connection === "live",
          ),
          { advance: true, attempts: 6_000 },
        );
        expect((yield* server.received).length).toBe(1);
      }),
    ));

  test("a send the server never answers is resent under the same id after the answer deadline", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const attempts: Array<MutationId> = [];
        const transport = SyncTransport.of({
          stream: server.transport.stream,
          mutate: (envelope) =>
            Effect.suspend(() => {
              attempts.push(envelope.mutationId);
              return attempts.length === 1 ? Effect.never : server.transport.mutate(envelope);
            }),
        });
        const registry = AtomRegistry.make();
        const retryReasons: Array<string> = [];
        const retrySchedule = Schedule.spaced("1 second").pipe(
          Schedule.tap(({ input }) =>
            Effect.sync(() => {
              if (input instanceof SyncTransportError) retryReasons.push(input.reason);
            }),
          ),
        );
        const context = yield* Layer.build(
          SyncClient.layerStack({ clientId: ClientId.make("c-1"), retrySchedule }).pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.succeed(SyncTransport, transport),
                PeerChannel.none,
                memoryStorage({ disk: makeMemoryDisk(), namespace: defaultMemoryNamespace }),
                registryLayer(registry),
              ),
            ),
          ),
        );
        const client = Context.get(context, SyncClient);
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));
        const { mutationId: sent } = yield* client.mutate(renameThread("t-1", "Unanswered edit"));
        yield* eventually(Effect.sync(() => attempts.length === 1));

        yield* TestClock.adjust(defaultAnswerDeadline);

        yield* eventually(
          Effect.map(client.status, (status) => status.pendingMutations === 0),
          { advance: true, attempts: 6_000 },
        );
        expect(attempts).toEqual([sent, sent]);
        expect((yield* server.received).map((envelope) => envelope.mutationId)).toEqual([sent]);
        expect(retryReasons).toEqual(["timeout"]);
      }),
    ));

  test("signOut stops syncing, wipes the user's cache and clears every atom", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const disk = makeMemoryDisk();
        yield* server.seed([{ entity: "thread", id: "t-1", scope: ZERNO, value: "cached" }]);
        const { client, registry } = yield* openClient({ server, disk });
        yield* client.flush;
        expect(disk.totalBytes()).toBeGreaterThan(0);
        expect(read(registry, client.entityAtom("thread", "t-1"))).toBe("cached");

        yield* client.signOut;
        expect(disk.totalBytes()).toBe(0);
        expect(read(registry, client.entityAtom("thread", "t-1"))).toBeUndefined();
        expect(read(registry, client.collectionAtom("thread", ZERNO))).toEqual([]);
        expect(read(registry, client.statusAtom)).toMatchObject({
          hydrated: false,
          syncSeq: 0,
          connection: "offline",
        });
        expect(yield* server.openStreams).toBe(0);
      }),
    ));

  test("a delta that settles a mutation in backoff interrupts its retry and dispatches the next", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const { client } = yield* openClient({
          server,
          retrySchedule: Schedule.spaced("1 hour"),
        });
        const first = MutationId.make("m-first");
        yield* server.handleMutations((envelope) =>
          envelope.mutationId === first
            ? Effect.fail(new SyncTransportError({ reason: "disconnected", message: "Lost" }))
            : Effect.succeed({
                _tag: "Applied" as const,
                mutationId: envelope.mutationId,
                syncSeq: SyncSeq.make(0),
              }),
        );
        yield* client.mutate(renameThread("t-1", "A", "m-first"));
        yield* client.mutate(renameThread("t-2", "B", "m-second"));
        yield* eventually(Effect.map(server.received, (received) => received.length === 1));

        yield* server.upsert(
          { entity: "thread", id: "t-1", scope: ZERNO, value: { title: "A" } },
          { ackMutationId: first },
        );
        yield* eventually(
          Effect.map(server.received, (received) =>
            received.some((envelope) => envelope.mutationId === MutationId.make("m-second")),
          ),
        );
        expect((yield* server.received).map((envelope) => envelope.mutationId)).toEqual([
          first,
          MutationId.make("m-second"),
        ]);
      }),
    ));

  test("a protocol error is not retried and rolls the mutation back", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const { client, registry } = yield* openClient({ server });
        const rollbacks = yield* collectRejections(client);
        yield* server.handleMutations(() =>
          Effect.fail(new SyncTransportError({ reason: "protocol", message: "Bad envelope" })),
        );
        yield* client.mutate(renameThread("t-1", "Broken", "m-bad"));
        expect(yield* Queue.take(rollbacks)).toMatchObject({
          mutationId: "m-bad",
          code: "protocol",
        });
        expect(read(registry, client.entityAtom("thread", "t-1"))).toBeUndefined();
        yield* TestClock.adjust("1 minute");
        expect((yield* server.received).length).toBe(1);
      }),
    ));

  test("an exhausted finite retry schedule parks the mutation until the next wake", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const { client } = yield* openClient({ server, retrySchedule: Schedule.recurs(2) });
        yield* server.handleMutations(() =>
          Effect.fail(new SyncTransportError({ reason: "disconnected", message: "Lost" })),
        );
        yield* client.mutate(renameThread("t-1", "Stuck", "m-stuck"));
        yield* eventually(Effect.map(server.received, (received) => received.length === 3));
        for (let index = 0; index < 200; index += 1) yield* Effect.yieldNow;
        expect((yield* server.received).length).toBe(3);
        expect((yield* client.pending).length).toBe(1);

        yield* server.handleMutations((envelope) =>
          Effect.succeed({
            _tag: "Rejected" as const,
            mutationId: envelope.mutationId,
            code: "gone",
            message: "Gone",
          }),
        );
        yield* client.mutate(renameThread("t-2", "Wakes", "m-wake"));
        yield* eventually(Effect.map(client.pending, (pending) => pending.length === 0));
      }),
    ));

  test("signOut closes the upstream stream before it wipes the cache", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const disk = makeMemoryDisk();
        const streamsAtWipe: Array<number> = [];
        const namespace = { appNamespace: "memory", userId: "user", schemaVersion: 1 };
        const driver = memoryDriver(disk, namespace);
        const storage = Layer.effect(
          SyncStorage,
          makeSyncStorage({
            namespace,
            driver: {
              ...driver,
              wipeUser: Effect.flatMap(server.openStreams, (open) =>
                Effect.andThen(
                  Effect.sync(() => streamsAtWipe.push(open)),
                  driver.wipeUser,
                ),
              ),
            },
          }),
        );
        const registry = AtomRegistry.make();
        const client = Context.get(
          yield* Layer.build(
            SyncClient.layerStack({
              clientId: ClientId.make("c-1"),
              initialScopes: Effect.succeed([ZERNO]),
            }).pipe(
              Layer.provide(
                Layer.mergeAll(
                  MemorySyncServer.transportLayer(server),
                  PeerChannel.none,
                  storage,
                  registryLayer(registry),
                ),
              ),
            ),
          ),
          SyncClient,
        );
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));
        expect(yield* server.openStreams).toBe(1);
        yield* client.signOut;
        expect(streamsAtWipe).toEqual([0]);
      }),
    ));

  test("acknowledging a parked mutation dispatches the next queued one without another wake", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const { client } = yield* openClient({ server, retrySchedule: Schedule.recurs(2) });
        yield* server.handleMutations(() =>
          Effect.fail(new SyncTransportError({ reason: "disconnected", message: "Lost" })),
        );
        yield* client.mutate(renameThread("t-1", "Stuck", "m-stuck"));
        yield* client.mutate(renameThread("t-2", "Queued", "m-next"));
        yield* eventually(Effect.map(server.received, (received) => received.length === 3));
        for (let index = 0; index < 200; index += 1) yield* Effect.yieldNow;
        expect((yield* server.received).map((envelope) => envelope.mutationId)).not.toContain(
          MutationId.make("m-next"),
        );

        yield* server.handleMutations((envelope) =>
          Effect.succeed({
            _tag: "Applied" as const,
            mutationId: envelope.mutationId,
            syncSeq: SyncSeq.make(0),
          }),
        );
        yield* server.upsert(
          { entity: "thread", id: "t-1", scope: ZERNO, value: { title: "Stuck" } },
          { ackMutationId: MutationId.make("m-stuck") },
        );
        yield* eventually(
          Effect.map(server.received, (received) =>
            received.some((envelope) => envelope.mutationId === MutationId.make("m-next")),
          ),
        );
      }),
    ));

  test("a ScopeEvict drops optimistic writes in that scope, their outbox rows, and reports rollbacks", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.seed([
          { entity: "thread", id: "t-1", scope: ZERNO, value: { title: "Z" } },
          { entity: "thread", id: "t-9", scope: OTHER, value: { title: "O" } },
        ]);
        yield* server.holdMutations;
        const disk = makeMemoryDisk();
        const { client, registry } = yield* openClient({ server, disk });
        const rollbacks = yield* collectRejections(client);

        yield* client.mutate({
          kind: "thread.rename",
          payload: null,
          patches: [
            { _tag: "Upsert", entity: "thread", id: "t-1", scope: ZERNO, value: { title: "Z2" } },
          ],
          mutationId: MutationId.make("m-z"),
        });
        yield* client.mutate({
          kind: "thread.delete",
          payload: null,
          patches: [{ _tag: "Delete", entity: "thread", id: "t-1" }],
          mutationId: MutationId.make("m-zd"),
        });
        yield* client.mutate({
          kind: "thread.rename",
          payload: null,
          patches: [
            { _tag: "Upsert", entity: "thread", id: "t-9", scope: OTHER, value: { title: "O2" } },
          ],
          mutationId: MutationId.make("m-o"),
        });
        expect(read(registry, client.entityAtom("thread", "t-9"))).toEqual({ title: "O2" });

        yield* server.send({ _tag: "ScopeEvict", scope: ZERNO, syncSeq: yield* server.syncSeq });
        yield* eventually(Effect.map(client.pending, (pending) => pending.length === 1));
        expect(read(registry, client.entityAtom("thread", "t-1"))).toBeUndefined();
        expect(read(registry, client.entityAtom("thread", "t-9"))).toEqual({ title: "O2" });
        const rolledBack = [yield* Queue.take(rollbacks), yield* Queue.take(rollbacks)];
        expect(rolledBack.map((rollback) => [rollback.mutationId, rollback.code])).toEqual([
          [MutationId.make("m-z"), "scope_evicted"],
          [MutationId.make("m-zd"), "scope_evicted"],
        ]);

        yield* client.flush;
        const persisted = openRows(disk).map((entry) => entry.mutationId);
        expect(persisted).toEqual([MutationId.make("m-o")]);
      }),
    ));

  test("a failed cache write is retried without waiting for another packet", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const disk = makeMemoryDisk();
        const namespace = { appNamespace: "memory", userId: "user", schemaVersion: 1 };
        const driver = memoryDriver(disk, namespace);
        let failures = 0;
        const storage = Layer.effect(
          SyncStorage,
          makeSyncStorage({
            namespace,
            driver: {
              ...driver,
              transact: (plan) =>
                failures > 0
                  ? Effect.suspend(() => {
                      failures -= 1;
                      return Effect.fail(
                        new SyncStorageError({ operation: "transact", message: "Quota" }),
                      );
                    })
                  : driver.transact(plan),
            },
          }),
        );
        const registry = AtomRegistry.make();
        const client = Context.get(
          yield* Layer.build(
            SyncClient.layerStack({
              clientId: ClientId.make("c-1"),
              initialScopes: Effect.succeed([ZERNO]),
            }).pipe(
              Layer.provide(
                Layer.mergeAll(
                  MemorySyncServer.transportLayer(server),
                  PeerChannel.none,
                  storage,
                  registryLayer(registry),
                ),
              ),
            ),
          ),
          SyncClient,
        );
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));
        yield* client.flush;
        failures = 2;
        yield* server.upsert({ entity: "thread", id: "t-2", scope: ZERNO, value: "fresh" });
        const persisted = Effect.sync(() =>
          Array.from(disk.databases.values()).some((database) =>
            database.records.has(recordKey({ entity: "thread", id: "t-2" })),
          ),
        );
        yield* eventually(persisted, { advance: true });
        expect(failures).toBe(0);
      }),
    ));

  test("a transport that drops right after its first packet backs off instead of spinning", () =>
    runTest(
      Effect.gen(function* () {
        let streams = 0;
        const transport = SyncTransport.of({
          stream: () =>
            Stream.suspend(() => {
              streams += 1;
              const bootstrap: SyncPacket = {
                _tag: "Bootstrap",
                snapshot: {
                  syncSeq: SyncSeq.make(1),
                  schemaVersion: 1,
                  records: [],
                  serverTime: 0,
                },
              };
              return Stream.succeed(bootstrap);
            }),
          mutate: () =>
            Effect.fail(new SyncTransportError({ reason: "offline", message: "Unused" })),
        });
        const registry = AtomRegistry.make();
        yield* Layer.build(
          SyncClient.layerStack({ clientId: ClientId.make("c-1") }).pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.succeed(SyncTransport, transport),
                PeerChannel.none,
                memoryStorage({ disk: makeMemoryDisk(), namespace: defaultMemoryNamespace }),
                registryLayer(registry),
              ),
            ),
          ),
        );
        yield* eventually(Effect.sync(() => streams === 1));
        for (let index = 0; index < 500; index += 1) yield* Effect.yieldNow;
        expect(streams).toBe(1);
        yield* TestClock.adjust("2 seconds");
        for (let index = 0; index < 50; index += 1) yield* Effect.yieldNow;
        expect(streams).toBeGreaterThan(1);
        expect(streams).toBeLessThanOrEqual(12);
      }),
    ));

  test("coalesceKey collapses 5 rapid queued mutations into 1 dispatched mutation while never dropping an in-flight mutation", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const disk = makeMemoryDisk();
        yield* server.seed([
          { entity: "card", id: "c-1", scope: ZERNO, value: { x: 0, label: "A" } },
        ]);
        yield* server.holdMutations;
        const { client, registry } = yield* openClient({ server, disk });

        const Card = defineSyncEntity({
          kind: "card",
          schema: Schema.Struct({ x: Schema.Number, label: Schema.String }),
        });
        const MoveCard = defineSyncMutation({
          kind: "card.move",
          payload: Schema.Struct({ id: Schema.String, x: Schema.Number }),
          coalesceKey: ({ id }) => `card.move:${id}`,
          optimistic: ({ id, x }) => [Card.merge(id, { x })],
        });

        const { mutationId: inFlightId } = yield* client.mutateTyped(MoveCard, {
          id: "c-1",
          x: 10,
        });
        const inFlightRequest = yield* server.nextMutation;
        expect(inFlightRequest.envelope.mutationId).toBe(inFlightId);

        let finalQueuedId: MutationId = inFlightId;
        for (const x of [20, 30, 40, 50, 60]) {
          finalQueuedId = (yield* client.mutateTyped(MoveCard, { id: "c-1", x })).mutationId;
        }

        expect(read(registry, client.entity(Card, "c-1"))).toEqual({ x: 60, label: "A" });
        expect((yield* client.pending).map((m) => m.envelope.mutationId)).toEqual([
          inFlightId,
          finalQueuedId,
        ]);
        const persistedIds = openRows(disk).map((entry) => entry.mutationId);
        expect(persistedIds).toEqual([inFlightId, finalQueuedId]);

        yield* server.upsert(
          { entity: "card", id: "c-1", scope: ZERNO, value: { x: 10, label: "A" } },
          { ackMutationId: inFlightId },
        );
        yield* inFlightRequest.respond({
          _tag: "Applied",
          mutationId: inFlightId,
          syncSeq: yield* server.syncSeq,
        });

        const secondRequest = yield* server.nextMutation;
        expect(secondRequest.envelope.mutationId).toBe(finalQueuedId);
        expect(secondRequest.envelope.payload).toEqual({ id: "c-1", x: 60 });
        yield* server.upsert(
          { entity: "card", id: "c-1", scope: ZERNO, value: { x: 60, label: "A" } },
          { ackMutationId: finalQueuedId },
        );
        yield* secondRequest.respond({
          _tag: "Applied",
          mutationId: finalQueuedId,
          syncSeq: yield* server.syncSeq,
        });

        yield* eventually(Effect.map(client.status, (status) => status.pendingMutations === 0));
        expect((yield* server.received).map((envelope) => envelope.mutationId)).toEqual([
          inFlightId,
          finalQueuedId,
        ]);
        expect(read(registry, client.entity(Card, "c-1"))).toEqual({ x: 60, label: "A" });
      }),
    ));

  test("SyncClient evaluates initialScopes on each stream open and reconnect", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.seed([
          { entity: "thread", id: "t-a", scope: PROJ_A, value: { title: "A" } },
          { entity: "thread", id: "t-b", scope: PROJ_B, value: { title: "B" } },
        ]);
        const activeScope = yield* Ref.make<ReadonlyArray<ScopeId>>([PROJ_A]);
        const registry = AtomRegistry.make();
        const context = yield* Layer.build(
          SyncClient.layerMemory({
            server,
            initialScopes: Ref.get(activeScope),
            reconnectSchedule: Schedule.spaced("10 millis"),
          }).pipe(Layer.provide(registryLayer(registry))),
        );
        const client = Context.get(context, SyncClient);
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));
        expect(read(registry, client.entityAtom("thread", "t-a"))).toEqual({ title: "A" });
        expect(read(registry, client.entityAtom("thread", "t-b"))).toBeUndefined();
        expect(Array.from(yield* server.subscribedScopes)).toEqual([PROJ_A]);

        yield* Ref.set(activeScope, [PROJ_B]);
        yield* server.disconnect;
        yield* eventually(
          Effect.map(server.subscribedScopes, (scopes) => scopes.has(PROJ_B)),
          { advance: true },
        );
        expect(read(registry, client.entityAtom("thread", "t-b"))).toEqual({ title: "B" });
      }),
    ));

  test("dynamic scopes persist per-scope hydratedScopes checkpoints and catch up via ScopeDeltas on reload", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const disk = makeMemoryDisk();
        yield* server.seed([
          { entity: "account", id: "self", scope: null, value: { name: "Ada" } },
          { entity: "thread", id: "t-a", scope: SCOPE_A, value: { title: "A1" } },
          { entity: "thread", id: "t-b", scope: SCOPE_B, value: { title: "B1" } },
        ]);

        const scope1 = yield* Scope.make();
        const registry1 = AtomRegistry.make();
        const ctx1 = yield* Layer.buildWithScope(
          SyncClient.layerMemory({
            server,
            disk,
          }).pipe(Layer.provide(registryLayer(registry1))),
          scope1,
        );
        const client1 = Context.get(ctx1, SyncClient);
        yield* eventually(Effect.map(client1.status, (status) => status.connection === "live"));

        expect(read(registry1, client1.entityAtom("account", "self"))).toEqual({ name: "Ada" });
        expect(read(registry1, client1.entityAtom("thread", "t-a"))).toBeUndefined();

        yield* client1.acquireScope(SCOPE_A).pipe(Scope.provide(scope1));
        yield* eventually(
          Effect.sync(() => read(registry1, client1.entityAtom("thread", "t-a")) !== undefined),
          { advance: true },
        );
        expect(read(registry1, client1.entityAtom("thread", "t-a"))).toEqual({ title: "A1" });
        expect(read(registry1, client1.entityAtom("thread", "t-b"))).toBeUndefined();
        yield* client1.flush;

        const inspectStorage = yield* makeSyncStorage({
          driver: memoryDriver(disk, defaultMemoryNamespace),
          namespace: defaultMemoryNamespace,
        });
        const saved = yield* inspectStorage.loadSnapshot;
        expect(Option.map(saved.meta, (meta) => meta.incomplete)).toEqual(Option.some(false));
        expect(Option.map(saved.meta, (meta) => meta.hydratedScopes?.[SCOPE_A]?.seq)).toEqual(
          Option.some(yield* server.syncSeq),
        );

        yield* Scope.close(scope1, Exit.void);

        yield* server.upsert({
          entity: "thread",
          id: "t-a-2",
          scope: SCOPE_A,
          value: { title: "A2" },
        });

        const scope2 = yield* Scope.make();
        const registry2 = AtomRegistry.make();
        const ctx2 = yield* Layer.buildWithScope(
          SyncClient.layerMemory({
            server,
            disk,
          }).pipe(Layer.provide(registryLayer(registry2))),
          scope2,
        );
        const client2 = Context.get(ctx2, SyncClient);
        yield* eventually(Effect.map(client2.status, (status) => status.connection === "live"));
        expect(read(registry2, client2.entityAtom("thread", "t-a"))).toEqual({ title: "A1" });

        yield* client2.acquireScope(SCOPE_A).pipe(Scope.provide(scope2));
        yield* eventually(
          Effect.sync(() => read(registry2, client2.entityAtom("thread", "t-a-2")) !== undefined),
          { advance: true },
        );
        expect(read(registry2, client2.entityAtom("thread", "t-a-2"))).toEqual({ title: "A2" });
        yield* Scope.close(scope2, Exit.void);
      }),
    ));

  test("prefetchScope hydrates cold scope without subscribing", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.seed([
          { entity: "thread", id: "t-a", scope: SCOPE_A, value: { title: "Prefetched" } },
        ]);
        const registry = AtomRegistry.make();
        const ctx = yield* Layer.build(
          SyncClient.layerMemory({
            server,
          }).pipe(Layer.provide(registryLayer(registry))),
        );
        const client = Context.get(ctx, SyncClient);
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));

        expect(read(registry, client.entityAtom("thread", "t-a"))).toBeUndefined();
        yield* client.prefetchScope(SCOPE_A);
        expect(read(registry, client.entityAtom("thread", "t-a"))).toEqual({ title: "Prefetched" });
        expect((yield* server.subscribedScopes).has(SCOPE_A)).toBe(false);
      }),
    ));

  test("coalescing replaces the outbox entry in one atomic storage commit so a failure never leaves disk empty", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const disk = makeMemoryDisk();
        yield* server.seed([{ entity: "card", id: "c-1", scope: ZERNO, value: { x: 0 } }]);
        yield* server.holdMutations;

        const baseDriver = memoryDriver(disk, defaultMemoryNamespace);
        let failNextCoalesce = false;
        const observedWrites: Array<{
          readonly deletes: number;
          readonly puts: number;
        }> = [];
        const wrappedDriver = {
          ...baseDriver,
          transact: <A>(plan: Parameters<typeof baseDriver.transact<A>>[0]) =>
            Effect.suspend(() => {
              if (failNextCoalesce) {
                failNextCoalesce = false;
                return Effect.fail(
                  new SyncStorageError({
                    operation: "transact",
                    message: "injected coalesce failure",
                  }),
                );
              }
              return baseDriver.transact((state) => {
                const [write, value] = plan(state);
                if (write.outboxDeletes.length > 0 || write.outboxPuts.length > 0) {
                  observedWrites.push({
                    deletes: write.outboxDeletes.length,
                    puts: write.outboxPuts.length,
                  });
                }
                return [write, value] as const;
              });
            }),
        };

        const storage = yield* makeSyncStorage({
          driver: wrappedDriver,
          namespace: defaultMemoryNamespace,
        });
        const registry = AtomRegistry.make();
        const context = yield* Layer.build(
          SyncClient.layerStack({
            clientId: ClientId.make("coalesce-client"),
            initialScopes: Effect.succeed([ZERNO]),
          }).pipe(
            Layer.provide(Layer.succeed(SyncStorage, storage)),
            Layer.provide(Layer.succeed(SyncTransport, server.transport)),
            Layer.provide(PeerChannel.none),
            Layer.provide(registryLayer(registry)),
          ),
        );
        const client = Context.get(context, SyncClient);
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));

        const Card = defineSyncEntity({
          kind: "card",
          schema: Schema.Struct({ x: Schema.Number }),
        });
        const MoveCard = defineSyncMutation({
          kind: "card.move",
          payload: Schema.Struct({ id: Schema.String, x: Schema.Number }),
          coalesceKey: ({ id }) => `card.move:${id}`,
          optimistic: ({ id, x }) => [Card.merge(id, { x })],
        });

        const { mutationId: firstId } = yield* client.mutateTyped(MoveCard, { id: "c-1", x: 10 });
        yield* server.nextMutation;
        const { mutationId: queuedId } = yield* client.mutateTyped(MoveCard, { id: "c-1", x: 20 });

        failNextCoalesce = true;
        const failed = yield* Effect.exit(client.mutateTyped(MoveCard, { id: "c-1", x: 30 }));
        expect(Exit.isFailure(failed)).toBe(true);
        expect(read(registry, client.entity(Card, "c-1"))).toEqual({ x: 20 });
        const afterFailure = openRows(disk).map((entry) => entry.mutationId);
        expect(afterFailure).toEqual([firstId, queuedId]);

        observedWrites.length = 0;
        const { mutationId: coalescedId } = yield* client.mutateTyped(MoveCard, {
          id: "c-1",
          x: 40,
        });
        expect(observedWrites).toEqual([{ deletes: 0, puts: 2 }]);
        const afterSuccess = openRows(disk).map((entry) => entry.mutationId);
        expect(afterSuccess).toEqual([firstId, coalescedId]);
      }),
    ));

  test("the worker never sends a coalesced mutation whose storage commit is pending or fails", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const disk = makeMemoryDisk();
        yield* server.seed([{ entity: "card", id: "c-1", scope: ZERNO, value: { x: 0 } }]);
        yield* server.holdMutations;

        const baseDriver = memoryDriver(disk, defaultMemoryNamespace);
        const gate = yield* Deferred.make<void>();
        let holdNextCommit = false;
        const gatedDriver = {
          ...baseDriver,
          transact: <A>(plan: Parameters<typeof baseDriver.transact<A>>[0]) =>
            Effect.suspend(() => {
              if (!holdNextCommit) return baseDriver.transact(plan);
              holdNextCommit = false;
              return Deferred.await(gate).pipe(
                Effect.andThen(
                  Effect.fail(new SyncStorageError({ operation: "transact", message: "quota" })),
                ),
              );
            }),
        };
        const storage = yield* makeSyncStorage({
          driver: gatedDriver,
          namespace: defaultMemoryNamespace,
        });
        const registry = AtomRegistry.make();
        const context = yield* Layer.build(
          SyncClient.layerStack({
            clientId: ClientId.make("gated-client"),
            initialScopes: Effect.succeed([ZERNO]),
          }).pipe(
            Layer.provide(Layer.succeed(SyncStorage, storage)),
            Layer.provide(Layer.succeed(SyncTransport, server.transport)),
            Layer.provide(PeerChannel.none),
            Layer.provide(registryLayer(registry)),
          ),
        );
        const client = Context.get(context, SyncClient);
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));

        const Card = defineSyncEntity({
          kind: "card",
          schema: Schema.Struct({ x: Schema.Number }),
        });
        const MoveCard = defineSyncMutation({
          kind: "card.move",
          payload: Schema.Struct({ id: Schema.String, x: Schema.Number }),
          coalesceKey: ({ id }) => `card.move:${id}`,
          optimistic: ({ id, x }) => [Card.merge(id, { x })],
        });

        const { mutationId: firstId } = yield* client.mutateTyped(MoveCard, { id: "c-1", x: 10 });
        const firstRequest = yield* server.nextMutation;
        const { mutationId: queuedId } = yield* client.mutateTyped(MoveCard, { id: "c-1", x: 20 });

        holdNextCommit = true;
        const pending = yield* Effect.forkChild(client.mutateTyped(MoveCard, { id: "c-1", x: 30 }));
        yield* eventually(Effect.sync(() => read(registry, client.entity(Card, "c-1"))?.x === 30));
        yield* firstRequest.respond({
          _tag: "Applied",
          mutationId: firstId,
          syncSeq: yield* server.syncSeq,
        });
        for (let turn = 0; turn < 50; turn += 1) yield* Effect.yieldNow;
        expect((yield* server.received).map((envelope) => envelope.mutationId)).toEqual([firstId]);

        yield* Deferred.succeed(gate, undefined);
        expect(Exit.isFailure(yield* Fiber.await(pending))).toBe(true);
        const nextRequest = yield* server.nextMutation;
        expect(nextRequest.envelope.mutationId).toBe(queuedId);
        expect(nextRequest.envelope.payload).toEqual({ id: "c-1", x: 20 });
        expect((yield* server.received).map((envelope) => envelope.mutationId)).toEqual([
          firstId,
          queuedId,
        ]);
      }),
    ));

  test("interrupting a coalesced enqueue mid-commit keeps the outbox in memory and on disk in agreement", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        const disk = makeMemoryDisk();
        yield* server.seed([{ entity: "card", id: "c-1", scope: ZERNO, value: { x: 0 } }]);
        yield* server.holdMutations;

        const baseDriver = memoryDriver(disk, defaultMemoryNamespace);
        const gate = yield* Deferred.make<void>();
        let holdNextCommit = false;
        const gatedDriver = {
          ...baseDriver,
          transact: <A>(plan: Parameters<typeof baseDriver.transact<A>>[0]) =>
            Effect.suspend(() => {
              if (!holdNextCommit) return baseDriver.transact(plan);
              holdNextCommit = false;
              return Deferred.await(gate).pipe(Effect.andThen(baseDriver.transact(plan)));
            }),
        };
        const storage = yield* makeSyncStorage({
          driver: gatedDriver,
          namespace: defaultMemoryNamespace,
        });
        const registry = AtomRegistry.make();
        const context = yield* Layer.build(
          SyncClient.layerStack({
            clientId: ClientId.make("interrupted-client"),
            initialScopes: Effect.succeed([ZERNO]),
          }).pipe(
            Layer.provide(Layer.succeed(SyncStorage, storage)),
            Layer.provide(Layer.succeed(SyncTransport, server.transport)),
            Layer.provide(PeerChannel.none),
            Layer.provide(registryLayer(registry)),
          ),
        );
        const client = Context.get(context, SyncClient);
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));

        const Card = defineSyncEntity({
          kind: "card",
          schema: Schema.Struct({ x: Schema.Number }),
        });
        const MoveCard = defineSyncMutation({
          kind: "card.move",
          payload: Schema.Struct({ id: Schema.String, x: Schema.Number }),
          coalesceKey: ({ id }) => `card.move:${id}`,
          optimistic: ({ id, x }) => [Card.merge(id, { x })],
        });

        const { mutationId: firstId } = yield* client.mutateTyped(MoveCard, { id: "c-1", x: 10 });
        const firstRequest = yield* server.nextMutation;
        yield* client.mutateTyped(MoveCard, { id: "c-1", x: 20 });

        holdNextCommit = true;
        const pending = yield* Effect.forkChild(client.mutateTyped(MoveCard, { id: "c-1", x: 30 }));
        yield* eventually(Effect.sync(() => read(registry, client.entity(Card, "c-1"))?.x === 30));
        const interrupting = yield* Effect.forkChild(Fiber.interrupt(pending));
        for (let turn = 0; turn < 20; turn += 1) yield* Effect.yieldNow;
        yield* Deferred.succeed(gate, undefined);
        yield* Fiber.join(interrupting);

        const onDisk = openRows(disk);
        expect(onDisk.map((entry) => entry.mutation.envelope.payload)).toEqual([
          { id: "c-1", x: 10 },
          { id: "c-1", x: 30 },
        ]);

        yield* firstRequest.respond({
          _tag: "Applied",
          mutationId: firstId,
          syncSeq: yield* server.syncSeq,
        });
        const nextRequest = yield* server.nextMutation;
        expect([nextRequest.envelope.mutationId]).toEqual(
          onDisk.slice(1).map((entry) => entry.mutation.envelope.mutationId),
        );
        expect(nextRequest.envelope.payload).toEqual({ id: "c-1", x: 30 });
      }),
    ));

  test("opening a client with an old-version cache discards old records and preserves queued outbox mutations", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const oldNs = { appNamespace: "memory", userId: "user", schemaVersion: 1 };
        const newNs = { appNamespace: "memory", userId: "user", schemaVersion: 2 };
        const oldStorageCtx = yield* Layer.build(memoryStorage({ disk, namespace: oldNs }));
        const oldStorage = Context.get(oldStorageCtx, SyncStorage);
        yield* oldStorage.commit({
          puts: [
            {
              record: {
                entity: "thread",
                id: "stale",
                scope: SCOPE_A,
                value: "old-value",
                updatedAt: 0,
              },
              tier: 1,
            },
          ],
          meta: {
            syncSeq: SyncSeq.make(9),
            schemaVersion: 1,
            hydratedScopes: { [SCOPE_A]: { seq: SyncSeq.make(9), lastUsedAt: 100 } },
          },
        });
        const oldDb = disk.databases.get("refect:memory:user:v1");
        if (oldDb === undefined) return yield* Effect.die("expected legacy v1 database");
        oldDb.outbox.set(MutationId.make("m-legacy"), {
          mutationId: MutationId.make("m-legacy"),
          order: 0,
          bytes: 120,
          state: { _tag: "Queued" },
          mutation: {
            envelope: {
              mutationId: MutationId.make("m-legacy"),
              clientId: ClientId.make("c-old"),
              kind: "thread.rename",
              payload: { id: "t-1", title: "Preserved" },
              createdAt: 5,
            },
            patches: [
              {
                _tag: "Upsert",
                entity: "thread",
                id: "t-1",
                scope: ScopeId.make("scope-a"),
                value: "Preserved",
              },
            ],
          },
        });

        const server = yield* MemorySyncServer.make();
        yield* server.seed([{ entity: "account", id: "self", scope: null, value: "fresh" }]);
        yield* server.holdMutations;

        const registry = AtomRegistry.make();
        const context = yield* Layer.build(
          SyncClient.layerMemory({
            disk,
            server,
            namespace: newNs,
            initialScopes: Effect.succeed([]),
          }).pipe(Layer.provide(registryLayer(registry))),
        );
        const client = Context.get(context, SyncClient);
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));

        expect(yield* server.streamRequests).toEqual([SyncSeq.make(0)]);
        expect(read(registry, client.entityAtom("thread", "stale"))).toBeUndefined();
        expect(read(registry, client.entityAtom("account", "self"))).toBe("fresh");
        expect(disk.databases.has("refect:memory:user:v1")).toBe(false);

        const dispatched = yield* server.nextMutation;
        expect(dispatched.envelope.mutationId).toBe(MutationId.make("m-legacy"));
        expect(dispatched.envelope.payload).toEqual({ id: "t-1", title: "Preserved" });
        const pending = yield* client.pending;
        expect(pending[0]?.patches[0]).toMatchObject({ scope: SCOPE_A });
      }),
    ));

  const landedWhileIncomplete = Effect.fnUntraced(function* (delivers: boolean) {
    const disk = makeMemoryDisk();
    const bootstrap: SyncPacket = {
      _tag: "Bootstrap",
      snapshot: {
        syncSeq: SyncSeq.make(5),
        schemaVersion: 1,
        records: [],
        serverTime: 1,
      },
    };
    const landed: SyncPacket = {
      _tag: "Delta",
      delta: {
        seq: SyncSeq.make(9),
        entity: "thread",
        id: "t-mine",
        scope: SCOPE_A,
        op: "upsert",
        value: "mine",
        at: 2,
        ackMutationId: null,
      },
    };
    const delivered = yield* Deferred.make<void>();
    const open = (stream: (sinceSeq: SyncSeq) => Stream.Stream<SyncPacket>) => {
      const registry = AtomRegistry.make();
      const layer = SyncClient.layerStack({
        clientId: ClientId.make("incomplete-client"),
        store: { persistDelay: "5 millis" },
      }).pipe(
        Layer.provide(
          Layer.succeed(
            SyncTransport,
            SyncTransport.of({
              stream,
              mutate: (envelope) =>
                Effect.succeed({
                  _tag: "Applied" as const,
                  mutationId: envelope.mutationId,
                  syncSeq: SyncSeq.make(9),
                }),
            }),
          ),
        ),
        Layer.provide(memoryStorage({ disk, namespace: defaultMemoryNamespace })),
        Layer.provide(PeerChannel.none),
        Layer.provide(registryLayer(registry)),
      );
      return Effect.map(Scope.make(), (scope) => ({ scope, registry, layer }));
    };
    const first = yield* open(() =>
      Stream.concat(
        Stream.succeed(bootstrap),
        delivers
          ? Stream.fromEffect(Deferred.await(delivered)).pipe(Stream.as(landed))
          : Stream.never,
      ).pipe(Stream.concat(Stream.never)),
    );
    const client = Context.get(yield* Layer.buildWithScope(first.layer, first.scope), SyncClient);
    yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));
    const write = yield* client.mutate({
      kind: "thread.create",
      payload: {},
      patches: [{ _tag: "Upsert", entity: "thread", id: "t-mine", scope: SCOPE_A, value: "mine" }],
    });
    expect((yield* write.settled)._tag).toBe("Applied");
    yield* Deferred.succeed(delivered, undefined);
    yield* TestClock.adjust("2 minutes");
    yield* client.flush;
    yield* TestClock.adjust("2 minutes");
    yield* client.flush;
    yield* Scope.close(first.scope, Exit.void);
    const outboxRows = Array.from(disk.databases.values()).flatMap((database) =>
      Array.from(database.outbox.values()),
    );
    const second = yield* open(() => Stream.never);
    const reopened = Context.get(
      yield* Layer.buildWithScope(second.layer, second.scope),
      SyncClient,
    );
    const shown = read(second.registry, reopened.entityAtom("thread", "t-mine"));
    yield* Scope.close(second.scope, Exit.void);
    return { outboxRows, shown };
  });

  test("a write that landed while the cache has not stored its seq still shows after a reload past its landing time", () =>
    runTest(
      Effect.gen(function* () {
        const { shown } = yield* landedWhileIncomplete(false);
        expect(shown).toBe("mine");
      }),
    ));

  test("a landed write leaves the shared outbox once the cache has stored the stream past it", () =>
    runTest(
      Effect.gen(function* () {
        const { outboxRows, shown } = yield* landedWhileIncomplete(true);
        expect(outboxRows).toEqual([]);
        expect(shown).toBe("mine");
      }),
    ));
});
