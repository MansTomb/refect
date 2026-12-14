import { describe, expect, test } from "bun:test";
import { Context, Deferred, Effect, Exit, Layer, PubSub, Scope, Stream } from "effect";
import { TestClock } from "effect/testing";
import { AtomRegistry } from "effect/reactivity";
import { MemorySyncServer } from "../src/client/memory-server";
import { makeMemoryBusNetwork, runHub } from "../src/client/multitab";
import { SyncTransportError } from "../src/client/model";
import { SyncClient } from "../src/client/runtime";
import { makeMemoryDisk, memoryStorage } from "../src/client/storage";
import {
  PeerChannel,
  SyncTransport,
  type Interface as TransportInterface,
} from "../src/client/transport";
import { ClientId, scopeId, syncSeqZero, type ScopeId } from "../src/protocol";
import { eventually, read, registryLayer, runTest } from "./client-harness";

const TASKS = scopeId("taskspace", "design");

const gatedServer = Effect.fnUntraced(function* () {
  const server = yield* MemorySyncServer.make();
  yield* server.seed([
    { entity: "workspace", id: "w-1", scope: null, value: "app" },
    { entity: "task", id: "t-1", scope: TASKS, value: "Draft hero" },
    { entity: "task", id: "t-2", scope: TASKS, value: "Pick palette" },
  ]);
  const gate = yield* Deferred.make<void>();
  let streamRequested = false;
  const transport: TransportInterface = {
    ...server.transport,
    stream: (sinceSeq, options) => {
      streamRequested = true;
      return Stream.unwrap(
        Effect.as(Deferred.await(gate), server.transport.stream(sinceSeq, options)),
      );
    },
  };
  return {
    server,
    transport,
    connect: Deferred.succeed(gate, undefined),
    streamRequested: Effect.sync(() => streamRequested),
  };
});

const openClient = Effect.fnUntraced(function* (
  transport: TransportInterface,
  initialScopes?: Effect.Effect<ReadonlyArray<ScopeId>>,
) {
  const registry = AtomRegistry.make();
  const layer = SyncClient.layerStack({
    clientId: ClientId.make("cold-load"),
    ...(initialScopes === undefined ? {} : { initialScopes }),
  }).pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.succeed(SyncTransport, SyncTransport.of(transport)),
        PeerChannel.none,
        memoryStorage({
          disk: makeMemoryDisk(),
          namespace: { appNamespace: "app", userId: "u-1", schemaVersion: 1 },
        }),
        registryLayer(registry),
      ),
    ),
  );
  const client = Context.get(yield* Layer.build(layer), SyncClient);
  const tasks = () => read(registry, client.collectionAtom("task", TASKS));
  const isLive = Effect.map(client.status, (status) => status.connection === "live");
  return { client, registry, tasks, isLive };
});

describe("cold load", () => {
  test("a failed subscription reconnects with the held task space and receives later changes", () =>
    runTest(
      Effect.gen(function* () {
        const { server, transport, connect } = yield* gatedServer();
        const { client, tasks, isLive } = yield* openClient({
          ...transport,
          subscribeScope: () =>
            Effect.fail(
              new SyncTransportError({ reason: "disconnected", message: "lost subscribe" }),
            ),
        });
        yield* connect;
        yield* eventually(isLive);
        yield* client.acquireScope(TASKS);
        yield* eventually(
          Effect.sync(() => tasks().length === 2),
          { advance: true },
        );
        yield* server.upsert({ entity: "task", id: "t-3", scope: TASKS, value: "Live" });
        yield* eventually(Effect.sync(() => tasks().includes("Live")));
      }),
    ));

  test("rows a screen prefetched before the first Bootstrap survive it", () =>
    runTest(
      Effect.gen(function* () {
        const { transport, connect } = yield* gatedServer();
        const { client, registry, tasks, isLive } = yield* openClient(transport);

        yield* client.prefetchScope(TASKS);
        expect(tasks()).toEqual(["Draft hero", "Pick palette"]);

        yield* connect;
        yield* eventually(isLive, { advance: true });
        expect(read(registry, client.entityAtom("workspace", "w-1"))).toBe("app");
        expect(tasks()).toEqual(["Draft hero", "Pick palette"]);
      }),
    ));

  test("a scope acquired while the stream connects receives live deltas once connected", () =>
    runTest(
      Effect.gen(function* () {
        const { server, transport, connect, streamRequested } = yield* gatedServer();
        const { client, tasks, isLive } = yield* openClient(transport);
        yield* eventually(streamRequested);

        const screen = yield* Scope.make();
        yield* client.acquireScope(TASKS).pipe(Scope.provide(screen));
        yield* connect;
        yield* eventually(isLive, { advance: true });
        yield* eventually(
          Effect.sync(() => tasks().length === 2),
          { advance: true },
        );

        yield* server.upsert({ entity: "task", id: "t-3", scope: TASKS, value: "Ship review" });
        yield* eventually(
          Effect.sync(() => tasks().includes("Ship review")),
          { advance: true },
        );
        expect((yield* server.subscribedScopes).has(TASKS)).toBe(true);
      }),
    ));

  test("an active scope prefetched before a newer Bootstrap is hydrated again instead of left empty", () =>
    runTest(
      Effect.gen(function* () {
        const { server, transport, connect } = yield* gatedServer();
        const routeResolved = yield* Deferred.make<void>();
        const { client, tasks, isLive } = yield* openClient(
          transport,
          Effect.as(Deferred.await(routeResolved), [TASKS]),
        );

        yield* client.prefetchScope(TASKS);
        expect(tasks()).toEqual(["Draft hero", "Pick palette"]);
        yield* server.upsert({ entity: "workspace", id: "w-1", scope: null, value: "renamed" });

        yield* Deferred.succeed(routeResolved, undefined);
        yield* connect;
        yield* eventually(isLive, { advance: true });
        yield* eventually(
          Effect.sync(() => tasks().length === 2),
          { advance: true },
        );

        yield* server.upsert({ entity: "task", id: "t-3", scope: TASKS, value: "Ship review" });
        yield* eventually(
          Effect.sync(() => tasks().includes("Ship review")),
          { advance: true },
        );
      }),
    ));
});

describe("multi-tab hub cold load", () => {
  test("a scope a tab acquires while the hub upstream connects is subscribed once it goes live", () =>
    runTest(
      Effect.gen(function* () {
        const { server, transport, connect, streamRequested } = yield* gatedServer();
        const network = yield* makeMemoryBusNetwork();
        const hubBus = yield* network.join;
        const tab = yield* network.join;
        const inbox = yield* tab.messages;
        yield* Effect.forkScoped(runHub({ bus: hubBus, upstream: transport }));
        while ((yield* PubSub.take(inbox))._tag !== "HubUp") yield* Effect.void;

        yield* tab.post({
          _tag: "Subscribe",
          tabId: "tab-1",
          subscriptionId: "sub-1",
          sinceSeq: syncSeqZero,
          activeScopes: [],
        });
        yield* eventually(streamRequested);
        yield* tab.post({
          _tag: "ScopeAcquire",
          tabId: "tab-1",
          scope: TASKS,
          sinceSeq: syncSeqZero,
        });
        for (let turn = 0; turn < 20; turn += 1) yield* Effect.yieldNow;

        yield* connect;
        yield* eventually(
          Effect.map(server.subscribedScopes, (scopes) => scopes.has(TASKS)),
          {
            advance: true,
          },
        );

        yield* server.upsert({ entity: "task", id: "t-3", scope: TASKS, value: "Ship review" });
        while (true) {
          const message = yield* PubSub.take(inbox);
          if (
            message._tag === "Packet" &&
            message.packet._tag === "Delta" &&
            message.packet.delta.id === "t-3"
          ) {
            break;
          }
        }
      }),
    ));
});

describe("scope linger", () => {
  const scopes = [
    scopeId("channel", "c-0"),
    scopeId("channel", "c-1"),
    scopeId("channel", "c-2"),
    scopeId("channel", "c-3"),
  ] as const;

  const lingerClient = Effect.fnUntraced(function* (maxLingeredScopes: number) {
    const server = yield* MemorySyncServer.make();
    const registry = AtomRegistry.make();
    const client = Context.get(
      yield* Layer.build(
        SyncClient.layerMemory({ server, scopeLinger: "60 seconds", maxLingeredScopes }).pipe(
          Layer.provide(registryLayer(registry)),
        ),
      ),
      SyncClient,
    );
    yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));
    const hold = Effect.fnUntraced(function* (scope: ScopeId) {
      const lease = yield* Scope.make();
      yield* client.acquireScope(scope).pipe(Scope.provide(lease));
      yield* eventually(Effect.map(server.subscribedScopes, (known) => known.has(scope)));
      return lease;
    });
    const subscribed = Effect.map(server.subscribedScopes, (known) =>
      scopes.filter((scope) => known.has(scope)),
    );
    return { client, hold, subscribed };
  });

  test("a scope released and acquired again within the linger window stays subscribed", () =>
    runTest(
      Effect.gen(function* () {
        const { hold, subscribed } = yield* lingerClient(8);
        const lease = yield* hold(scopes[0]);
        yield* Scope.close(lease, Exit.void);
        yield* TestClock.adjust("59 seconds");
        expect(yield* subscribed).toEqual([scopes[0]]);

        const again = yield* hold(scopes[0]);
        yield* TestClock.adjust("2 minutes");
        expect(yield* subscribed).toEqual([scopes[0]]);

        yield* Scope.close(again, Exit.void);
        yield* TestClock.adjust("61 seconds");
        yield* eventually(Effect.map(subscribed, (known) => known.length === 0));
      }),
    ));

  test("lingering beyond the cap unsubscribes the oldest released scope first", () =>
    runTest(
      Effect.gen(function* () {
        const { hold, subscribed } = yield* lingerClient(2);
        for (const scope of scopes.slice(0, 3)) {
          yield* Scope.close(yield* hold(scope), Exit.void);
        }
        yield* eventually(Effect.map(subscribed, (known) => known.length === 2));
        expect(yield* subscribed).toEqual([scopes[1], scopes[2]]);
      }),
    ));
});
