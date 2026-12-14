import { describe, expect, test } from "bun:test";
import {
  Context,
  Deferred,
  Duration,
  Effect,
  Exit,
  Fiber,
  Layer,
  PubSub,
  Scope,
  Stream,
} from "effect";
import { AtomRegistry } from "effect/reactivity";
import { TestClock } from "effect/testing";
import { MemorySyncServer } from "../src/client/memory-server";
import {
  layerCoordinated,
  makeMemoryBusNetwork,
  makeMemoryLeaderElection,
  navigatorLocksElection,
  runHub,
  type LeaderElection,
  type LockManagerLike,
  type TabBus,
  type TabMessage,
} from "../src/client/multitab";
import { SyncTransportError, entityRef } from "../src/client/model";
import { SyncTransport, type Interface as TransportInterface } from "../src/client/transport";
import { SyncClient } from "../src/client/runtime";
import { SyncStore } from "../src/client/store";
import { makeMemoryDisk, memoryStorage, type MemoryDisk } from "../src/client/storage";
import {
  ClientId,
  SyncSeq,
  scopeId,
  syncSeqZero,
  type ScopeId,
  type SyncPacket,
} from "../src/protocol";
import { eventually, read, registryLayer, runTest } from "./client-harness";

const ZERNO = scopeId("repo", "zerno");
const OTHER = scopeId("repo", "other");
const REPO_A = scopeId("repo", "a");
const REPO_B = scopeId("repo", "b");
const REPO_SHARED = scopeId("repo", "shared");

interface Tab {
  readonly client: SyncClient["Service"];
  readonly registry: AtomRegistry.AtomRegistry;
  readonly scope: Scope.Closeable;
}

const openTab = Effect.fnUntraced(function* (options: {
  readonly name: string;
  readonly server: MemorySyncServer["Service"];
  readonly bus: Effect.Effect<TabBus, never, Scope.Scope>;
  readonly election: LeaderElection;
  readonly disk: MemoryDisk;
  readonly scopeReleaseGrace?: Duration.Input;
  readonly initialScope?: ScopeId | null;
  readonly upstream?: Layer.Layer<SyncTransport>;
}) {
  const registry = AtomRegistry.make();
  const scope = yield* Scope.make();
  const layer = SyncClient.layerStack({
    clientId: ClientId.make(options.name),
    scopeLinger: 0,
    ...(options.initialScope === undefined
      ? {}
      : {
          initialScopes: Effect.succeed(
            options.initialScope === null ? [] : [options.initialScope],
          ),
        }),
  }).pipe(
    Layer.provide(
      Layer.mergeAll(
        layerCoordinated({
          bus: options.bus,
          election: options.election,
          upstream: options.upstream ?? MemorySyncServer.transportLayer(options.server),
          tabId: options.name,
          ...(options.scopeReleaseGrace === undefined
            ? {}
            : { scopeReleaseGrace: options.scopeReleaseGrace }),
        }),
        memoryStorage({
          disk: options.disk,
          namespace: { appNamespace: "app", userId: "u-1", schemaVersion: 1 },
        }),
        registryLayer(registry),
      ),
    ),
  );
  const client = Context.get(yield* Layer.buildWithScope(layer, scope), SyncClient);
  const tab: Tab = { client, registry, scope };
  return tab;
});

const isLive = (tab: Tab) =>
  Effect.map(tab.client.status, (status) => status.connection === "live");

const setup = Effect.fnUntraced(function* (options?: {
  readonly scopeReleaseGrace?: Duration.Input;
  readonly initialScope?: ScopeId | null;
}) {
  const server = yield* MemorySyncServer.make();
  yield* server.seed([{ entity: "thread", id: "t-1", scope: ZERNO, value: "seeded" }]);
  const network = yield* makeMemoryBusNetwork();
  const election = yield* makeMemoryLeaderElection();
  const disk = makeMemoryDisk();
  const initialScope = options?.initialScope === undefined ? ZERNO : options.initialScope;
  const open = (
    name: string,
    overrides: {
      readonly upstream?: Layer.Layer<SyncTransport>;
      readonly bus?: Effect.Effect<TabBus, never, Scope.Scope>;
    } = {},
  ) =>
    openTab({
      name,
      server,
      bus: overrides.bus ?? network.join,
      election,
      disk,
      initialScope,
      ...(overrides.upstream === undefined ? {} : { upstream: overrides.upstream }),
      ...(options?.scopeReleaseGrace === undefined
        ? {}
        : { scopeReleaseGrace: options.scopeReleaseGrace }),
    });
  return { server, open, disk, network };
});

test("the leading tab recovers a failed channel subscription for its followers", () =>
  runTest(
    Effect.gen(function* () {
      const { server, open } = yield* setup({ initialScope: null });
      const channel = scopeId("channel", "general");
      yield* server.upsert({ entity: "chat_message", id: "m1", scope: channel, value: "Earlier" });
      const leader = yield* open("leader", {
        upstream: Layer.succeed(SyncTransport, {
          ...server.transport,
          subscribeScope: () =>
            Effect.fail(new SyncTransportError({ reason: "offline", message: "lost subscribe" })),
        }),
      });
      yield* eventually(isLive(leader), { advance: true });
      const tab = yield* open("reader");
      yield* eventually(isLive(tab), { advance: true });
      yield* tab.client.acquireScope(channel).pipe(Scope.provide(tab.scope));
      const messages = tab.client.collectionAtom("chat_message", channel);
      yield* eventually(
        Effect.sync(() => read(tab.registry, messages).includes("Earlier")),
        { advance: true },
      );
      yield* server.upsert({ entity: "chat_message", id: "m2", scope: channel, value: "Later" });
      yield* eventually(
        Effect.sync(() => read(tab.registry, messages).includes("Later")),
        { advance: true },
      );
      yield* Scope.close(tab.scope, Exit.void);
      yield* Scope.close(leader.scope, Exit.void);
    }),
  ));

const makeFakeLocks = () => {
  let held = false;
  const queue: Array<() => void> = [];
  const pump = () => {
    if (held) return;
    const next = queue.shift();
    if (next === undefined) return;
    held = true;
    next();
  };
  const locks: LockManagerLike = {
    query: () => Promise.resolve({ held: [] }),
    request: (_name, { signal }, callback) =>
      new Promise((resolve, reject) => {
        if (signal.aborted) return reject(new Error("AbortError"));
        const grant = () => {
          signal.removeEventListener("abort", abort);
          void callback().finally(() => {
            held = false;
            resolve(undefined);
            pump();
          });
        };
        const abort = () => {
          const index = queue.indexOf(grant);
          if (index < 0) return;
          queue.splice(index, 1);
          reject(new Error("AbortError"));
        };
        signal.addEventListener("abort", abort);
        queue.push(grant);
        pump();
      }),
  };
  return { locks, queued: () => queue.length, held: () => held };
};

const startHub = Effect.fnUntraced(function* (bufferLimit: number) {
  const server = yield* MemorySyncServer.make();
  yield* server.seed([{ entity: "thread", id: "t-1", scope: ZERNO, value: "seeded" }]);
  const network = yield* makeMemoryBusNetwork();
  const hubBus = yield* network.join;
  const tab = yield* network.join;
  const inbox = yield* tab.messages;
  let freshSnapshotsFail = false;
  const upstream: TransportInterface = {
    ...server.transport,
    stream: (sinceSeq, streamOptions) =>
      freshSnapshotsFail && sinceSeq === 0
        ? Stream.fail(new SyncTransportError({ reason: "offline", message: "Snapshot failed" }))
        : server.transport.stream(sinceSeq, streamOptions),
  };
  yield* Effect.forkScoped(runHub({ bus: hubBus, upstream, bufferLimit }));
  while ((yield* PubSub.take(inbox))._tag !== "HubUp") yield* Effect.void;
  const seen: Array<TabMessage> = [];
  const answerTo = Effect.fnUntraced(function* (subscriptionId: string, sinceSeq: SyncSeq) {
    yield* tab.post({
      _tag: "Subscribe",
      tabId: subscriptionId,
      subscriptionId,
      sinceSeq,
      activeScopes: [
        { scope: ZERNO, sinceSeq: syncSeqZero },
        { scope: OTHER, sinceSeq: syncSeqZero },
      ],
    });
    while (true) {
      const message = yield* PubSub.take(inbox);
      seen.push(message);
      if (
        (message._tag === "Catchup" || message._tag === "CatchupFailed") &&
        message.subscriptionId === subscriptionId
      ) {
        return message;
      }
    }
  });
  const catchup = (subscriptionId: string, sinceSeq: SyncSeq) =>
    Effect.flatMap(answerTo(subscriptionId, sinceSeq), (message) =>
      message._tag === "Catchup" ? Effect.succeed(message.packets) : Effect.die(message),
    );
  const failFreshSnapshots = Effect.sync(() => {
    freshSnapshotsFail = true;
  });
  const packetSeen = (predicate: (packet: SyncPacket) => boolean) =>
    Effect.gen(function* () {
      while (true) {
        const message = yield* PubSub.take(inbox);
        if (message._tag === "Packet" && predicate(message.packet)) return;
      }
    });
  return { server, catchup, answerTo, seen, failFreshSnapshots, packetSeen };
});

const unansweredUpstream = (server: MemorySyncServer["Service"]) =>
  Layer.succeed(
    SyncTransport,
    SyncTransport.of({ stream: server.transport.stream, mutate: () => Effect.never }),
  );

const withoutOutboxPosts = (bus: Effect.Effect<TabBus, never, Scope.Scope>) =>
  Effect.map(bus, (joined): TabBus => ({
    ...joined,
    post: (message) => (message._tag === "Outbox" ? Effect.void : joined.post(message)),
  }));

const rename = (value: string) => ({
  kind: "thread.rename",
  payload: { value },
  patches: [{ _tag: "Upsert" as const, entity: "thread", id: "t-1", scope: ZERNO, value }],
});

const receivedIds = (server: MemorySyncServer["Service"]) =>
  Effect.map(server.received, (received) => received.map((envelope) => envelope.mutationId));

describe("multi-tab coordination", () => {
  test("all tabs share one upstream stream and see the same server deltas", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const first = yield* open("tab-1");
        const second = yield* open("tab-2");
        const third = yield* open("tab-3");
        yield* eventually(isLive(first), { advance: true });
        yield* eventually(isLive(second), { advance: true });
        yield* eventually(isLive(third), { advance: true });
        expect(yield* server.openStreams).toBe(1);

        for (const tab of [first, second, third]) {
          expect(read(tab.registry, tab.client.entityAtom("thread", "t-1"))).toBe("seeded");
        }
        yield* server.upsert({ entity: "thread", id: "t-2", scope: ZERNO, value: "fresh" });
        for (const tab of [first, second, third]) {
          yield* eventually(
            Effect.sync(
              () => read(tab.registry, tab.client.entityAtom("thread", "t-2")) === "fresh",
            ),
          );
        }
        expect(yield* server.openStreams).toBe(1);
      }),
    ));

  test("an optimistic write in one tab shows in another before the server answers", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const leader = yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* eventually(isLive(leader), { advance: true });
        yield* eventually(isLive(follower), { advance: true });
        yield* server.holdMutations;

        const { mutationId } = yield* follower.client.mutate({
          kind: "thread.rename",
          payload: { title: "From tab 2" },
          patches: [
            { _tag: "Upsert", entity: "thread", id: "t-1", scope: ZERNO, value: "From tab 2" },
          ],
        });
        yield* eventually(
          Effect.sync(
            () => read(leader.registry, leader.client.entityAtom("thread", "t-1")) === "From tab 2",
          ),
        );

        const request = yield* server.nextMutation;
        expect(request.envelope.clientId).toBe(ClientId.make("tab-2"));
        expect(yield* server.openStreams).toBe(1);
        yield* server.upsert(
          { entity: "thread", id: "t-1", scope: ZERNO, value: "From tab 2" },
          { ackMutationId: mutationId },
        );
        yield* request.respond({
          _tag: "Applied",
          mutationId,
          syncSeq: yield* server.syncSeq,
        });
        for (const tab of [leader, follower]) {
          yield* eventually(
            Effect.map(tab.client.status, (status) => status.pendingMutations === 0),
          );
          expect(read(tab.registry, tab.client.collectionAtom("thread", ZERNO))).toEqual([
            "From tab 2",
          ]);
        }
      }),
    ));

  test("a rejected mutation rolls back in every tab", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const leader = yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* eventually(isLive(leader), { advance: true });
        yield* eventually(isLive(follower), { advance: true });
        yield* server.holdMutations;

        yield* leader.client.mutate({
          kind: "thread.rename",
          payload: null,
          patches: [{ _tag: "Upsert", entity: "thread", id: "t-1", scope: ZERNO, value: "nope" }],
        });
        yield* eventually(
          Effect.sync(
            () => read(follower.registry, follower.client.entityAtom("thread", "t-1")) === "nope",
          ),
        );
        const request = yield* server.nextMutation;
        yield* request.respond({
          _tag: "Rejected",
          mutationId: request.envelope.mutationId,
          code: "denied",
          message: "No access",
        });
        for (const tab of [leader, follower]) {
          yield* eventually(
            Effect.sync(
              () => read(tab.registry, tab.client.entityAtom("thread", "t-1")) === "seeded",
            ),
          );
        }
      }),
    ));

  test("a follower takes over the single upstream when the leader tab closes", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const leader = yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* eventually(isLive(leader), { advance: true });
        yield* eventually(isLive(follower), { advance: true });

        yield* Scope.close(leader.scope, Exit.void);
        yield* eventually(
          Effect.gen(function* () {
            return (yield* server.openStreams) === 1 && (yield* isLive(follower));
          }),
          { advance: true },
        );
        yield* server.upsert({
          entity: "thread",
          id: "t-3",
          scope: ZERNO,
          value: "after handover",
        });
        yield* eventually(
          Effect.sync(
            () =>
              read(follower.registry, follower.client.entityAtom("thread", "t-3")) ===
              "after handover",
          ),
          { advance: true },
        );
        expect(yield* server.openStreams).toBe(1);

        yield* follower.client.mutate({
          kind: "thread.rename",
          payload: null,
          patches: [{ _tag: "Upsert", entity: "thread", id: "t-3", scope: ZERNO, value: "x" }],
        });
        yield* eventually(
          Effect.map(server.received, (received) => received.length === 1),
          {
            advance: true,
          },
        );
      }),
    ));

  test("signing out in one tab stops the shared upstream and signs every sibling out", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open, disk } = yield* setup();
        const leader = yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* eventually(isLive(leader), { advance: true });
        yield* eventually(isLive(follower), { advance: true });
        yield* leader.client.flush;
        expect(disk.totalBytes()).toBeGreaterThan(0);

        yield* leader.client.signOut;
        expect(disk.totalBytes()).toBe(0);
        yield* eventually(
          Effect.gen(function* () {
            const status = yield* follower.client.status;
            return (
              (yield* server.openStreams) === 0 &&
              !status.hydrated &&
              status.connection === "offline"
            );
          }),
        );
        expect(
          read(follower.registry, follower.client.entityAtom("thread", "t-1")),
        ).toBeUndefined();
        expect(disk.totalBytes()).toBe(0);
      }),
    ));

  test("closing a queued follower aborts its lock request instead of hanging", () =>
    runTest(
      Effect.gen(function* () {
        const fake = makeFakeLocks();
        const election = navigatorLocksElection(
          { leader: "leader", presence: "tab:" },
          () => fake.locks,
        );
        const leading = yield* Deferred.make<void>();
        const leader = yield* Effect.forkChild(
          election.runAsLeader(
            Deferred.succeed(leading, undefined).pipe(Effect.andThen(Effect.never)),
          ),
        );
        yield* Deferred.await(leading);
        const follower = yield* Effect.forkChild(election.runAsLeader(Effect.never));
        yield* eventually(Effect.sync(() => fake.queued() === 1));

        yield* Fiber.interrupt(follower);
        expect(fake.queued()).toBe(0);
        expect(fake.held()).toBe(true);

        yield* Fiber.interrupt(leader);
        yield* eventually(Effect.sync(() => !fake.held()));
      }),
    ));

  test("a Reset at the subscriber's cursor is replayed in catch-up", () =>
    runTest(
      Effect.gen(function* () {
        const hub = yield* startHub(100);
        const seq = yield* hub.server.syncSeq;
        yield* hub.catchup("first", seq);
        yield* hub.server.send({
          _tag: "Reset",
          reason: "compacted",
          snapshot: {
            syncSeq: seq,
            schemaVersion: 1,
            records: [
              { entity: "thread", id: "t-9", scope: ZERNO, value: "granted", updatedAt: 0 },
            ],
            serverTime: 0,
          },
        });
        yield* hub.packetSeen((packet) => packet._tag === "Reset");
        const packets = yield* hub.catchup("rejoin", seq);
        expect(packets.map((packet) => packet._tag)).toEqual(["Reset"]);
      }),
    ));

  test("a rejoining tab bootstraps when a ScopeEvict at its cursor fell off the buffer", () =>
    runTest(
      Effect.gen(function* () {
        const hub = yield* startHub(2);
        const seq = yield* hub.server.syncSeq;
        yield* hub.catchup("first", seq);
        yield* hub.server.send({ _tag: "ScopeEvict", scope: ZERNO, syncSeq: seq });
        yield* hub.server.upsert({ entity: "thread", id: "t-2", scope: OTHER, value: "a" });
        const last = yield* hub.server.upsert({
          entity: "thread",
          id: "t-3",
          scope: OTHER,
          value: "b",
        });
        yield* hub.packetSeen((packet) => packet._tag === "Delta" && packet.delta.seq === last.seq);

        const packets = yield* hub.catchup("rejoin", seq);
        expect(packets[0]?._tag).toBe("Bootstrap");
      }),
    ));

  test("a late joiner whose fresh snapshot fails is told alone; healthy tabs stay attached", () =>
    runTest(
      Effect.gen(function* () {
        const hub = yield* startHub(2);
        const seq = yield* hub.server.syncSeq;
        yield* hub.catchup("first", seq);
        yield* hub.server.send({ _tag: "ScopeEvict", scope: ZERNO, syncSeq: seq });
        yield* hub.server.upsert({ entity: "thread", id: "t-2", scope: OTHER, value: "a" });
        const last = yield* hub.server.upsert({
          entity: "thread",
          id: "t-3",
          scope: OTHER,
          value: "b",
        });
        yield* hub.packetSeen((packet) => packet._tag === "Delta" && packet.delta.seq === last.seq);
        yield* hub.failFreshSnapshots;

        const answer = yield* hub.answerTo("rejoin", seq);
        expect(answer._tag).toBe("CatchupFailed");
        expect(hub.seen.some((message) => message._tag === "UpstreamDown")).toBe(false);
        expect(yield* hub.server.openStreams).toBe(1);
      }),
    ));

  test("a protocol failure clears the optimistic overlay in sibling tabs", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const leader = yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* eventually(isLive(leader), { advance: true });
        yield* eventually(isLive(follower), { advance: true });
        const gate = yield* Deferred.make<void>();
        yield* server.handleMutations(() =>
          Deferred.await(gate).pipe(
            Effect.andThen(
              Effect.fail(new SyncTransportError({ reason: "protocol", message: "Bad envelope" })),
            ),
          ),
        );

        yield* follower.client.mutate({
          kind: "thread.rename",
          payload: null,
          patches: [{ _tag: "Upsert", entity: "thread", id: "t-1", scope: ZERNO, value: "bad" }],
        });
        yield* eventually(
          Effect.sync(
            () => read(leader.registry, leader.client.entityAtom("thread", "t-1")) === "bad",
          ),
        );
        yield* Deferred.succeed(gate, undefined);
        for (const tab of [leader, follower]) {
          yield* eventually(
            Effect.gen(function* () {
              const status = yield* tab.client.status;
              return (
                status.pendingMutations === 0 &&
                read(tab.registry, tab.client.entityAtom("thread", "t-1")) === "seeded"
              );
            }),
          );
        }
      }),
    ));

  test("concurrent sign-outs both wait for the shared shutdown before wiping", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open, disk } = yield* setup();
        const leader = yield* open("tab-1");
        yield* eventually(isLive(leader), { advance: true });
        yield* leader.client.flush;
        expect(disk.totalBytes()).toBeGreaterThan(0);

        yield* Effect.all([leader.client.signOut, leader.client.signOut], {
          concurrency: "unbounded",
        });
        expect(yield* server.openStreams).toBe(0);
        expect(disk.totalBytes()).toBe(0);
      }),
    ));

  test("coalescing a queued mutation supersedes its peer optimistic entry in sibling tabs", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const leader = yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* eventually(isLive(leader), { advance: true });
        yield* eventually(isLive(follower), { advance: true });
        yield* server.holdMutations;

        const { mutationId: firstId } = yield* follower.client.mutate({
          kind: "thread.rename",
          payload: { step: 1 },
          coalesceKey: "rename:t-1",
          patches: [{ _tag: "Upsert", entity: "thread", id: "t-1", scope: ZERNO, value: "v1" }],
        });
        const firstRequest = yield* server.nextMutation;
        expect(firstRequest.envelope.mutationId).toBe(firstId);

        const { mutationId: secondId } = yield* follower.client.mutate({
          kind: "thread.rename",
          payload: { step: 2 },
          coalesceKey: "rename:t-1",
          patches: [{ _tag: "Upsert", entity: "thread", id: "t-1", scope: ZERNO, value: "v2" }],
        });
        const { mutationId: thirdId } = yield* follower.client.mutate({
          kind: "thread.rename",
          payload: { step: 3 },
          coalesceKey: "rename:t-1",
          patches: [{ _tag: "Upsert", entity: "thread", id: "t-1", scope: ZERNO, value: "v3" }],
        });

        yield* eventually(
          Effect.gen(function* () {
            const leaderPending = (yield* leader.client.pending).map(
              (mutation) => mutation.envelope.mutationId,
            );
            return (
              read(leader.registry, leader.client.entityAtom("thread", "t-1")) === "v3" &&
              !leaderPending.includes(secondId) &&
              leaderPending.includes(thirdId)
            );
          }),
        );
      }),
    ));

  test("two tabs on different scopes share one upstream stream and closing one tab releases only its scope", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup({
          scopeReleaseGrace: "50 millis",
          initialScope: null,
        });
        yield* server.seed([
          { entity: "thread", id: "t-a", scope: REPO_A, value: "in-a" },
          { entity: "thread", id: "t-b", scope: REPO_B, value: "in-b" },
        ]);

        const tab1 = yield* open("tab-1");
        const tab2 = yield* open("tab-2");
        yield* eventually(isLive(tab1), { advance: true });
        yield* eventually(isLive(tab2), { advance: true });
        expect(yield* server.openStreams).toBe(1);

        const scope1 = yield* Scope.make();
        yield* tab1.client.acquireScope(REPO_A).pipe(Scope.provide(scope1));
        const scope2 = yield* Scope.make();
        yield* tab2.client.acquireScope(REPO_B).pipe(Scope.provide(scope2));

        yield* eventually(
          Effect.gen(function* () {
            const subscribed = yield* server.subscribedScopes;
            return subscribed.has(REPO_A) && subscribed.has(REPO_B);
          }),
          { advance: true },
        );
        yield* eventually(
          Effect.sync(
            () =>
              read(tab1.registry, tab1.client.entityAtom("thread", "t-a")) === "in-a" &&
              read(tab2.registry, tab2.client.entityAtom("thread", "t-b")) === "in-b",
          ),
          { advance: true },
        );
        expect(yield* server.openStreams).toBe(1);

        yield* Scope.close(scope1, Exit.void);
        yield* Scope.close(tab1.scope, Exit.void);
        yield* TestClock.adjust("100 millis");

        yield* eventually(
          Effect.gen(function* () {
            const subscribed = yield* server.subscribedScopes;
            return !subscribed.has(REPO_A) && subscribed.has(REPO_B);
          }),
          { advance: true },
        );
        expect(yield* server.openStreams).toBe(1);

        yield* server.upsert({ entity: "thread", id: "t-b-2", scope: REPO_B, value: "live-b" });
        yield* eventually(
          Effect.sync(
            () => read(tab2.registry, tab2.client.entityAtom("thread", "t-b-2")) === "live-b",
          ),
          { advance: true },
        );

        yield* Scope.close(scope2, Exit.void);
        yield* Scope.close(tab2.scope, Exit.void);
      }),
    ));

  test("two tabs acquiring the same scope keep it subscribed until both release it", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup({
          scopeReleaseGrace: "50 millis",
          initialScope: null,
        });
        yield* server.seed([{ entity: "thread", id: "t-s", scope: REPO_SHARED, value: "shared" }]);

        const tab1 = yield* open("tab-1");
        const tab2 = yield* open("tab-2");
        yield* eventually(isLive(tab1), { advance: true });
        yield* eventually(isLive(tab2), { advance: true });

        const hold1 = yield* Scope.make();
        const hold2 = yield* Scope.make();
        yield* tab1.client.acquireScope(REPO_SHARED).pipe(Scope.provide(hold1));
        yield* tab2.client.acquireScope(REPO_SHARED).pipe(Scope.provide(hold2));

        yield* eventually(
          Effect.map(server.subscribedScopes, (scopes) => scopes.has(REPO_SHARED)),
          { advance: true },
        );

        yield* Scope.close(hold1, Exit.void);
        yield* TestClock.adjust("100 millis");
        for (let i = 0; i < 20; i += 1) yield* Effect.yieldNow;
        expect((yield* server.subscribedScopes).has(REPO_SHARED)).toBe(true);

        yield* Scope.close(hold2, Exit.void);
        yield* TestClock.adjust("100 millis");
        yield* eventually(
          Effect.map(server.subscribedScopes, (scopes) => !scopes.has(REPO_SHARED)),
          { advance: true },
        );

        yield* Scope.close(tab1.scope, Exit.void);
        yield* Scope.close(tab2.scope, Exit.void);
      }),
    ));

  test("follower prefetchScope routes through the leader without opening a second upstream stream", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup({
          scopeReleaseGrace: "50 millis",
          initialScope: null,
        });
        yield* server.seed([{ entity: "thread", id: "t-a", scope: REPO_A, value: "warmed" }]);

        const leader = yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* eventually(isLive(leader), { advance: true });
        yield* eventually(isLive(follower), { advance: true });

        expect(
          read(follower.registry, follower.client.entityAtom("thread", "t-a")),
        ).toBeUndefined();
        yield* follower.client.prefetchScope(REPO_A);
        expect(read(follower.registry, follower.client.entityAtom("thread", "t-a"))).toBe("warmed");
        expect(yield* server.openStreams).toBe(1);

        yield* Scope.close(leader.scope, Exit.void);
        yield* Scope.close(follower.scope, Exit.void);
      }),
    ));

  test("purges revoked scope packets from the leader replay buffer and drops delayed prefetch or hydrate responses older than revocation", () =>
    runTest(
      Effect.gen(function* () {
        const prefetchStarted = yield* Deferred.make<void>();
        const releasePrefetch = yield* Deferred.make<void>();
        const baseServer = yield* MemorySyncServer.make();
        yield* baseServer.seed([
          { entity: "project_summary", id: "a", scope: REPO_A, value: "summary-a" },
          { entity: "thread", id: "t-a", scope: REPO_A, value: "secret-a" },
          { entity: "thread", id: "t-b", scope: REPO_B, value: "keep-b" },
        ]);
        const basePrefetch = baseServer.transport.prefetchScope;
        if (basePrefetch === undefined) return yield* Effect.die("expected prefetchScope");
        const delayedTransport: SyncTransport["Service"] = {
          ...baseServer.transport,
          prefetchScope: (scope, sinceSeq) =>
            scope === REPO_A
              ? basePrefetch(scope, syncSeqZero).pipe(
                  Effect.tap(() => Deferred.succeed(prefetchStarted, undefined)),
                  Effect.flatMap((result) =>
                    Deferred.await(releasePrefetch).pipe(Effect.as(result)),
                  ),
                )
              : basePrefetch(scope, sinceSeq),
        };

        const network = yield* makeMemoryBusNetwork();
        const election = yield* makeMemoryLeaderElection();
        const openDelayedTab = Effect.fnUntraced(function* (tabId: string) {
          const scope = yield* Scope.make();
          const registry = AtomRegistry.make();
          const layer = SyncClient.layerStack({
            clientId: ClientId.make(tabId),
            store: {
              persistDelay: "1 hour",
              tierOf: (r) => (r.scope === null || r.entity === "project_summary" ? 0 : 1),
            },
            initialScopes: Effect.succeed([]),
          }).pipe(
            Layer.provideMerge(
              layerCoordinated({
                bus: network.join,
                election,
                upstream: Layer.succeed(SyncTransport, delayedTransport),
                tabId,
                scopeReleaseGrace: "50 millis",
              }),
            ),
            Layer.provideMerge(
              memoryStorage({
                disk: makeMemoryDisk(),
                namespace: { appNamespace: "app", userId: tabId, schemaVersion: 1 },
              }),
            ),
            Layer.provide(registryLayer(registry)),
          );
          const context = yield* Layer.buildWithScope(layer, scope);
          return {
            client: Context.get(context, SyncClient),
            store: Context.get(context, SyncStore),
            registry,
            scope,
          };
        });

        const leader = yield* openDelayedTab("tab-1");
        yield* eventually(isLive(leader), { advance: true });

        const holdA = yield* Scope.make();
        yield* leader.client.acquireScope(REPO_A).pipe(Scope.provide(holdA));
        yield* eventually(
          Effect.sync(
            () => read(leader.registry, leader.client.entityAtom("thread", "t-a")) === "secret-a",
          ),
          { advance: true },
        );

        const seqBeforeRevoke = yield* baseServer.syncSeq;
        const inFlightPrefetch = yield* Effect.forkChild(
          leader.client.prefetchScope(REPO_A).pipe(Effect.asVoid),
        );
        const follower = yield* openDelayedTab("tab-2");
        yield* eventually(isLive(follower), { advance: true });
        const followerPrefetch = yield* Effect.forkChild(follower.client.prefetchScope(REPO_A));
        yield* Deferred.await(prefetchStarted);

        const evictSeq = SyncSeq.make(seqBeforeRevoke + 1);
        yield* baseServer.send({ _tag: "ScopeEvict", scope: REPO_A, syncSeq: evictSeq });
        yield* eventually(
          Effect.sync(
            () =>
              read(leader.registry, leader.client.entityAtom("thread", "t-a")) === undefined &&
              read(follower.registry, follower.client.entityAtom("thread", "t-a")) === undefined,
          ),
          { advance: true },
        );

        yield* Deferred.succeed(releasePrefetch, undefined);
        yield* Fiber.join(inFlightPrefetch);
        yield* Fiber.join(followerPrefetch);
        for (let i = 0; i < 20; i += 1) yield* Effect.yieldNow;

        expect(read(leader.registry, leader.client.entityAtom("thread", "t-a"))).toBeUndefined();
        expect(
          read(follower.registry, follower.client.entityAtom("thread", "t-a")),
        ).toBeUndefined();

        yield* follower.store.apply({
          _tag: "ScopeHydrate",
          scope: REPO_A,
          syncSeq: seqBeforeRevoke,
          records: [
            { entity: "thread", id: "t-a", scope: REPO_A, value: "stale-hydrate", updatedAt: 1 },
          ],
        });
        expect(
          read(follower.registry, follower.client.entityAtom("thread", "t-a")),
        ).toBeUndefined();

        const lateJoiner = yield* openDelayedTab("tab-3");
        yield* eventually(isLive(lateJoiner), { advance: true });
        for (let i = 0; i < 20; i += 1) yield* Effect.yieldNow;
        expect(
          read(lateJoiner.registry, lateJoiner.client.entityAtom("thread", "t-a")),
        ).toBeUndefined();
        expect(
          read(lateJoiner.registry, lateJoiner.client.entityAtom("project_summary", "a")),
        ).toBeUndefined();

        yield* Scope.close(holdA, Exit.void);
        yield* Scope.close(lateJoiner.scope, Exit.void);
        yield* Scope.close(follower.scope, Exit.void);
        yield* Scope.close(leader.scope, Exit.void);
      }),
    ));

  test("a write the leader queued and never sent goes out from the promoted tab under the same id", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const leader = yield* open("tab-1", { upstream: unansweredUpstream(server) });
        const follower = yield* open("tab-2");
        yield* eventually(isLive(leader), { advance: true });
        yield* eventually(isLive(follower), { advance: true });

        const queued = yield* leader.client.mutate(rename("from the leader"));
        yield* eventually(Effect.map(follower.client.pending, (pending) => pending.length === 1));
        yield* Scope.close(leader.scope, Exit.void);
        yield* eventually(
          Effect.map(receivedIds(server), (ids) => ids.includes(queued.mutationId)),
          { advance: true },
        );
        expect(yield* receivedIds(server)).toEqual([queued.mutationId]);
        yield* eventually(Effect.map(follower.client.pending, (pending) => pending.length === 0));
      }),
    ));

  test("a write a follower queued just before closing is dispatched by the leader", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const leader = yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* eventually(isLive(leader), { advance: true });
        yield* eventually(isLive(follower), { advance: true });

        const queued = yield* follower.client
          .mutate(rename("from the follower"))
          .pipe(Effect.tap(() => Scope.close(follower.scope, Exit.void)));

        yield* eventually(
          Effect.map(receivedIds(server), (ids) => ids.includes(queued.mutationId)),
          { advance: true },
        );
        yield* eventually(Effect.map(leader.client.pending, (pending) => pending.length === 0));
      }),
    ));

  test("a write whose tab died before broadcasting it is dispatched by the promoted leader", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open, network } = yield* setup();
        const leader = yield* open("tab-1", {
          upstream: unansweredUpstream(server),
          bus: withoutOutboxPosts(network.join),
        });
        const follower = yield* open("tab-2");
        yield* eventually(isLive(leader), { advance: true });
        yield* eventually(isLive(follower), { advance: true });

        const queued = yield* leader.client.mutate(rename("never broadcast"));
        yield* leader.client.flush;
        expect(yield* follower.client.pending).toEqual([]);
        yield* Scope.close(leader.scope, Exit.void);

        yield* eventually(
          Effect.map(receivedIds(server), (ids) => ids.includes(queued.mutationId)),
          { advance: true },
        );
        yield* eventually(Effect.map(follower.client.pending, (pending) => pending.length === 0));
      }),
    ));

  test("two tabs hydrating the same stored write dispatch it once", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const writer = yield* open("tab-0", { upstream: unansweredUpstream(server) });
        yield* eventually(isLive(writer), { advance: true });
        const stored = yield* writer.client.mutate(rename("stored"));
        yield* Scope.close(writer.scope, Exit.void);

        const first = yield* open("tab-1");
        const second = yield* open("tab-2");
        yield* eventually(isLive(first), { advance: true });
        yield* eventually(isLive(second), { advance: true });
        for (const tab of [first, second]) {
          yield* eventually(
            Effect.map(tab.client.pending, (pending) => pending.length === 0),
            {
              advance: true,
            },
          );
        }
        yield* TestClock.adjust("5 minutes");
        expect(yield* receivedIds(server)).toEqual([stored.mutationId]);
      }),
    ));

  test("a refused creation in one tab withdraws a dependent written in another tab", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const creator = yield* open("tab-1");
        const replier = yield* open("tab-2");
        yield* eventually(isLive(creator), { advance: true });
        yield* eventually(isLive(replier), { advance: true });
        yield* server.holdMutations;

        const thread = entityRef("thread", "t-new");
        const add = yield* creator.client.mutate({
          kind: "AddThread",
          payload: null,
          patches: [],
          scope: ZERNO,
          creates: [thread],
        });
        const refused = yield* server.nextMutation;
        expect(refused.envelope.mutationId).toBe(add.mutationId);
        const post = yield* replier.client.mutate({
          kind: "PostMessage",
          payload: null,
          patches: [],
          scope: ZERNO,
          dependsOn: [thread],
        });
        yield* eventually(Effect.map(creator.client.pending, (pending) => pending.length === 2));

        yield* refused.respond({
          _tag: "Rejected",
          mutationId: add.mutationId,
          code: "Forbidden",
          message: "No access",
        });
        expect(yield* post.settled).toEqual({
          _tag: "Rejected",
          code: "Forbidden",
          message: "No access",
          causedBy: add.mutationId,
        });
        for (const tab of [creator, replier]) {
          yield* eventually(Effect.map(tab.client.pending, (pending) => pending.length === 0));
        }
        yield* TestClock.adjust("5 minutes");
        expect(yield* receivedIds(server)).toEqual([add.mutationId]);
      }),
    ));
});
