import { describe, expect, test } from "bun:test";
import { Context, Effect, Layer, Queue, Stream } from "effect";
import { AtomRegistry } from "effect/reactivity";
import { TestClock } from "effect/testing";
import { MemorySyncServer } from "../src/client/memory-server";
import { entityRef, type MutationRejection } from "../src/client/model";
import { SyncClient, defaultMemoryNamespace } from "../src/client/runtime";
import {
  makeMemoryDisk,
  makeSyncStorage,
  memoryDriver,
  SyncStorage,
  type MemoryDisk,
} from "../src/client/storage";
import { PeerChannel, defaultAnswerDeadline } from "../src/client/transport";
import { ClientId, MutationId, ScopeId, SyncSeq, type MutationEnvelope } from "../src/protocol";
import { eventually, registryLayer, runTest } from "./client-harness";

const openClient = Effect.fnUntraced(function* (server: MemorySyncServer["Service"]) {
  const disk = makeMemoryDisk();
  const driver = memoryDriver(disk, defaultMemoryNamespace);
  const settledCommits: Array<ReadonlyArray<MutationId>> = [];
  const storage = Layer.effect(
    SyncStorage,
    makeSyncStorage({
      namespace: defaultMemoryNamespace,
      driver: {
        ...driver,
        transact: (plan) =>
          driver.transact((state) => {
            const [write, result] = plan(state);
            const settled = write.outboxPuts
              .filter((row) => row.state._tag === "Settled")
              .map((row) => row.mutationId);
            if (settled.length > 0) settledCommits.push(settled);
            return [write, result];
          }),
      },
    }),
  );
  const registry = AtomRegistry.make();
  const client = Context.get(
    yield* Layer.build(
      SyncClient.layerStack({ clientId: ClientId.make("c-1") }).pipe(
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
  return { client, disk, settledCommits };
});

const thread = (id: string) => entityRef("thread", id);

const write = (
  kind: string,
  options: {
    readonly creates?: string;
    readonly dependsOn?: string;
    readonly after?: "scope";
    readonly mutationId?: string;
    readonly coalesceKey?: string;
  } = {},
) => ({
  kind,
  payload: { kind },
  patches: [],
  scope: ScopeId.make("project:p-1"),
  ...(options.creates === undefined ? {} : { creates: [thread(options.creates)] }),
  ...(options.dependsOn === undefined ? {} : { dependsOn: [thread(options.dependsOn)] }),
  ...(options.after === undefined ? {} : { after: options.after }),
  ...(options.mutationId === undefined ? {} : { mutationId: MutationId.make(options.mutationId) }),
  ...(options.coalesceKey === undefined ? {} : { coalesceKey: options.coalesceKey }),
});

const durableOrder = (disk: MemoryDisk) =>
  Array.from(disk.databases.values()).flatMap((database) =>
    Array.from(database.outbox.values())
      .filter((entry) => entry.state._tag !== "Settled")
      .toSorted((left, right) => left.order - right.order)
      .map((entry) => entry.mutationId),
  );

const pendingIds = (client: SyncClient["Service"]) =>
  Effect.map(client.pending, (pending) => pending.map((mutation) => mutation.envelope.mutationId));

const kindsReceived = (server: MemorySyncServer["Service"]) =>
  Effect.map(server.received, (received) => received.map((envelope) => envelope.kind));

const settleAll = (yields = 200) =>
  Effect.gen(function* () {
    for (let index = 0; index < yields; index += 1) yield* Effect.yieldNow;
  });

describe("causal lanes", () => {
  test("a write on thread A that hangs past several answer deadlines never delays a write on thread B", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.handleMutations((envelope: MutationEnvelope) =>
          envelope.kind === "hang"
            ? Effect.never
            : Effect.map(server.syncSeq, (syncSeq) => ({
                _tag: "Applied" as const,
                mutationId: envelope.mutationId,
                syncSeq,
              })),
        );
        const { client } = yield* openClient(server);

        const stuck = yield* client.mutate(write("hang", { dependsOn: "a" }));
        yield* settleAll();
        for (let deadline = 0; deadline < 3; deadline += 1) {
          yield* TestClock.adjust(defaultAnswerDeadline);
          yield* TestClock.adjust("30 seconds");
        }
        const attemptsOnA = (yield* server.received).length;
        expect(attemptsOnA).toBeGreaterThanOrEqual(3);

        const other = yield* client.mutate(write("post", { dependsOn: "b" }));
        expect((yield* other.settled)._tag).toBe("Applied");
        expect(yield* client.pending).toHaveLength(1);
        expect((yield* client.pending)[0]?.envelope.mutationId).toBe(stuck.mutationId);
      }),
    ));

  test("four writes the server never answers free their lanes for a disjoint fifth write at the answer deadline", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.handleMutations((envelope: MutationEnvelope) =>
          envelope.kind === "hang"
            ? Effect.never
            : Effect.map(server.syncSeq, (syncSeq) => ({
                _tag: "Applied" as const,
                mutationId: envelope.mutationId,
                syncSeq,
              })),
        );
        const { client } = yield* openClient(server);

        for (const busy of ["a", "b", "c", "d"]) {
          yield* client.mutate(write("hang", { dependsOn: busy }));
        }
        yield* client.mutate(write("post", { dependsOn: "e" }));
        yield* settleAll();
        expect(yield* kindsReceived(server)).toEqual(["hang", "hang", "hang", "hang"]);

        yield* TestClock.adjust(defaultAnswerDeadline);
        yield* eventually(Effect.map(kindsReceived(server), (kinds) => kinds.includes("post")));
      }),
    ));

  test("a write on thread A waits for the earlier write on thread A", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client } = yield* openClient(server);

        const first = yield* client.mutate(write("first", { dependsOn: "a" }));
        yield* client.mutate(write("second", { dependsOn: "a" }));
        const request = yield* server.nextMutation;
        yield* settleAll();
        expect(yield* kindsReceived(server)).toEqual(["first"]);

        yield* request.respond({
          _tag: "Applied",
          mutationId: first.mutationId,
          syncSeq: yield* server.syncSeq,
        });
        expect((yield* server.nextMutation).envelope.kind).toBe("second");
      }),
    ));

  test("an undeclared mutation keeps today's order within its scope", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client } = yield* openClient(server);

        const undeclared = yield* client.mutate(write("move"));
        yield* client.mutate(write("post", { dependsOn: "b" }));
        yield* client.mutate(write("move-again"));
        const request = yield* server.nextMutation;
        yield* settleAll();
        expect(yield* kindsReceived(server)).toEqual(["move"]);

        yield* request.respond({
          _tag: "Applied",
          mutationId: undeclared.mutationId,
          syncSeq: yield* server.syncSeq,
        });
        const next = yield* server.nextMutation;
        expect(next.envelope.kind).toBe("post");
        yield* settleAll();
        expect(yield* kindsReceived(server)).toEqual(["move", "post"]);
      }),
    ));

  test('after: "scope" waits for earlier writes in its scope but never holds later independent ones', () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client } = yield* openClient(server);

        const draft = yield* client.mutate(write("add-draft", { creates: "d" }));
        const runAll = yield* client.mutate(write("run-drafts", { after: "scope" }));
        const added = yield* server.nextMutation;
        yield* settleAll();
        expect(yield* kindsReceived(server)).toEqual(["add-draft"]);

        yield* added.respond({
          _tag: "Applied",
          mutationId: draft.mutationId,
          syncSeq: yield* server.syncSeq,
        });
        const running = yield* server.nextMutation;
        expect(running.envelope.mutationId).toBe(runAll.mutationId);

        const reply = yield* client.mutate(write("post", { dependsOn: "b" }));
        const posted = yield* server.nextMutation;
        expect(posted.envelope.mutationId).toBe(reply.mutationId);
      }),
    ));
});

describe("coalescing", () => {
  test("a coalescing write never jumps over an earlier write on the same thread", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client, disk } = yield* openClient(server);

        const held = yield* client.mutate(write("rename", { dependsOn: "t" }));
        const request = yield* server.nextMutation;
        const firstPin = yield* client.mutate(
          write("pin", { dependsOn: "t", coalesceKey: "pin:t" }),
        );
        const post = yield* client.mutate(write("post", { dependsOn: "t" }));
        const secondPin = yield* client.mutate(
          write("pin", { dependsOn: "t", coalesceKey: "pin:t" }),
        );
        yield* client.flush;
        const order = [held, firstPin, post, secondPin].map(({ mutationId }) => mutationId);
        expect(yield* pendingIds(client)).toEqual(order);
        expect(durableOrder(disk)).toEqual(order);

        yield* request.respond({
          _tag: "Applied",
          mutationId: held.mutationId,
          syncSeq: yield* server.syncSeq,
        });
        for (const next of [firstPin, post, secondPin]) {
          const sent = yield* server.nextMutation;
          expect(sent.envelope.mutationId).toBe(next.mutationId);
          yield* sent.respond({
            _tag: "Applied",
            mutationId: next.mutationId,
            syncSeq: yield* server.syncSeq,
          });
        }
      }),
    ));

  test("a write coalesces into the latest same-thread write when an earlier one must stay before a Run all", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client, disk } = yield* openClient(server);

        const held = yield* client.mutate(write("rename", { dependsOn: "t" }));
        yield* server.nextMutation;
        const pin = () => client.mutate(write("pin", { dependsOn: "t", coalesceKey: "pin:t" }));
        const firstPin = yield* pin();
        const runAll = yield* client.mutate(write("run-drafts", { after: "scope" }));
        const secondPin = yield* pin();
        const thirdPin = yield* pin();
        expect(yield* secondPin.settled).toEqual({ _tag: "Superseded", by: thirdPin.mutationId });
        yield* client.flush;
        const order = [held, firstPin, runAll, thirdPin].map(({ mutationId }) => mutationId);
        expect(yield* pendingIds(client)).toEqual(order);
        expect(durableOrder(disk)).toEqual(order);
      }),
    ));

  test("a write still waiting for a free send slot is coalesced and never sent", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client } = yield* openClient(server);

        for (const busy of ["a", "b", "c", "d"]) {
          yield* client.mutate(write("hang", { dependsOn: busy }));
          yield* server.nextMutation;
        }
        const waiting = yield* client.mutate(
          write("pin", { dependsOn: "e", coalesceKey: "pin:e" }),
        );
        yield* settleAll();
        const replacement = yield* client.mutate(
          write("pin", { dependsOn: "e", coalesceKey: "pin:e" }),
        );
        expect(yield* waiting.settled).toEqual({ _tag: "Superseded", by: replacement.mutationId });

        yield* TestClock.adjust(defaultAnswerDeadline);
        yield* eventually(
          Effect.map(server.received, (received) =>
            received.some(({ mutationId }) => mutationId === replacement.mutationId),
          ),
        );
        const sent = (yield* server.received).map(({ mutationId }) => mutationId);
        expect(sent).not.toContain(waiting.mutationId);
      }),
    ));

  test("a coalesced write takes the replaced write's place at the end in memory and on disk alike", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client, disk } = yield* openClient(server);

        const held = yield* client.mutate(write("rename", { dependsOn: "t" }));
        yield* server.nextMutation;
        const firstPin = yield* client.mutate(
          write("pin", { dependsOn: "t", coalesceKey: "pin:t" }),
        );
        const other = yield* client.mutate(write("post", { dependsOn: "u" }));
        const secondPin = yield* client.mutate(
          write("pin", { dependsOn: "t", coalesceKey: "pin:t" }),
        );
        expect(yield* firstPin.settled).toEqual({
          _tag: "Superseded",
          by: secondPin.mutationId,
        });
        yield* client.flush;
        const order = [held, other, secondPin].map(({ mutationId }) => mutationId);
        expect(yield* pendingIds(client)).toEqual(order);
        expect(durableOrder(disk)).toEqual(order);
      }),
    ));
  test("a later write on a new thread never replaces the queued write that creates it", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client, disk } = yield* openClient(server);

        const held = yield* client.mutate(write("undeclared"));
        const request = yield* server.nextMutation;
        const create = yield* client.mutate(
          write("create", { creates: "t", coalesceKey: "title:t" }),
        );
        const rename = yield* client.mutate(
          write("rename", { dependsOn: "t", coalesceKey: "title:t" }),
        );
        yield* client.flush;
        const order = [held, create, rename].map(({ mutationId }) => mutationId);
        expect(yield* pendingIds(client)).toEqual(order);
        expect(durableOrder(disk)).toEqual(order);

        yield* request.respond({
          _tag: "Applied",
          mutationId: held.mutationId,
          syncSeq: yield* server.syncSeq,
        });
        const sent = yield* server.nextMutation;
        expect(sent.envelope.mutationId).toBe(create.mutationId);
      }),
    ));
});

describe("creation cascade", () => {
  test("a rejected creation withdraws its queued dependents in one commit, sends none of them and reports one rejection", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client, disk, settledCommits } = yield* openClient(server);
        const rejections = yield* Queue.unbounded<MutationRejection>();
        yield* Effect.forkScoped(
          Stream.runForEach(client.rejections, (rejection) => Queue.offer(rejections, rejection)),
        );

        const add = yield* client.mutate(write("AddThread", { creates: "t" }));
        const post = yield* client.mutate(write("PostMessage", { dependsOn: "t" }));
        const read = yield* client.mutate(write("ReadThread", { dependsOn: "t" }));
        const unrelated = yield* client.mutate(write("PostMessage", { dependsOn: "other" }));
        yield* client.flush;
        const refused = yield* server.nextMutation;
        expect(refused.envelope.mutationId).toBe(add.mutationId);
        const independent = yield* server.nextMutation;
        expect(independent.envelope.mutationId).toBe(unrelated.mutationId);
        settledCommits.length = 0;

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
        expect((yield* read.settled)._tag).toBe("Rejected");
        yield* client.flush;

        expect(settledCommits).toEqual([[add.mutationId, post.mutationId, read.mutationId]]);
        expect(durableOrder(disk)).toEqual([unrelated.mutationId]);
        const sent = (yield* server.received).map((envelope) => envelope.mutationId);
        expect(sent).not.toContain(post.mutationId);
        expect(sent).not.toContain(read.mutationId);

        const rejection = yield* Queue.take(rejections);
        expect(rejection.mutationId).toBe(add.mutationId);
        expect(rejection.cascaded.map(({ mutationId }) => mutationId)).toEqual([
          post.mutationId,
          read.mutationId,
        ]);
        yield* TestClock.adjust("1 minute");
        expect(yield* Queue.size(rejections)).toBe(0);
      }),
    ));

  test("an evicted scope withdraws a queued creation with its dependents as one rejection", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const { client } = yield* openClient(server);
        const rejections = yield* Queue.unbounded<MutationRejection>();
        yield* Effect.forkScoped(
          Stream.runForEach(client.rejections, (rejection) => Queue.offer(rejections, rejection)),
        );
        const add = yield* client.mutate(write("AddThread", { creates: "t" }));
        const post = yield* client.mutate(write("PostMessage", { dependsOn: "t" }));
        yield* server.nextMutation;

        yield* server.send({
          _tag: "ScopeEvict",
          scope: ScopeId.make("project:p-1"),
          syncSeq: SyncSeq.make((yield* server.syncSeq) + 1),
        });

        expect(yield* add.settled).toEqual({ _tag: "Evicted", scope: ScopeId.make("project:p-1") });
        expect((yield* post.settled)._tag).toBe("Rejected");
        const rejection = yield* Queue.take(rejections);
        expect(rejection.mutationId).toBe(add.mutationId);
        expect(rejection.cascaded.map(({ mutationId }) => mutationId)).toEqual([post.mutationId]);
        expect(yield* Queue.size(rejections)).toBe(0);
      }),
    ));
});
