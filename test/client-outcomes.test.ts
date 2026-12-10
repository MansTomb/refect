import { describe, expect, test } from "bun:test";
import { Context, Duration, Effect, Exit, Fiber, Layer, Queue, Scope, Stream } from "effect";
import { AtomRegistry } from "effect/reactivity";
import { TestClock } from "effect/testing";
import { MemorySyncServer } from "../src/client/memory-server";
import { type MutationRejection } from "../src/client/model";
import { SyncClient } from "../src/client/runtime";
import { ScopeId, type MutationId } from "../src/protocol";
import { defaultSlowThreshold } from "../src/client/store";
import { makeMemoryDisk } from "../src/client/storage";
import { eventually, registryLayer, runTest } from "./client-harness";

const openClient = Effect.fnUntraced(function* (server: MemorySyncServer["Service"]) {
  const registry = AtomRegistry.make();
  const context = yield* Layer.build(
    SyncClient.layerMemory({ server, disk: makeMemoryDisk() }).pipe(
      Layer.provide(registryLayer(registry)),
    ),
  );
  const client = Context.get(context, SyncClient);
  yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));
  return client;
});

const ZERNO = ScopeId.make("zerno");

const rename = (id: string, title: string, coalesce = false) => ({
  kind: "thread.rename",
  payload: { id, title },
  patches: [{ _tag: "Upsert" as const, entity: "thread", id, scope: ZERNO, value: { title } }],
  ...(coalesce ? { coalesceKey: `rename:${id}` } : {}),
});

const collectRejections = Effect.fnUntraced(function* (client: SyncClient["Service"]) {
  const rejections = yield* Queue.unbounded<MutationRejection>();
  yield* Effect.forkScoped(
    Stream.runForEach(client.rejections, (rejection) => Queue.offer(rejections, rejection)),
  );
  return rejections;
});

describe("mutation outcomes", () => {
  test("every terminal transition settles the handle exactly once with its own kind", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const client = yield* openClient(server);

        const applied = yield* client.mutate(rename("t-1", "A"));
        const rejected = yield* client.mutate(rename("t-2", "B"));
        const superseded = yield* client.mutate(rename("t-3", "C1", true));
        const successor = yield* client.mutate(rename("t-3", "C2", true));
        const evicted = yield* client.mutate(rename("t-4", "D"));

        expect(yield* superseded.settled).toEqual({ _tag: "Superseded", by: successor.mutationId });

        const first = yield* server.nextMutation;
        expect(first.envelope.mutationId).toBe(applied.mutationId);
        yield* first.respond({
          _tag: "Applied",
          mutationId: applied.mutationId,
          syncSeq: yield* server.syncSeq,
        });
        expect(yield* applied.settled).toEqual({ _tag: "Applied", syncSeq: yield* server.syncSeq });

        const second = yield* server.nextMutation;
        yield* second.respond({
          _tag: "Rejected",
          mutationId: rejected.mutationId,
          code: "denied",
          message: "No access",
        });
        expect(yield* rejected.settled).toEqual({
          _tag: "Rejected",
          code: "denied",
          message: "No access",
        });

        yield* server.nextMutation;
        yield* server.send({ _tag: "ScopeEvict", scope: ZERNO, syncSeq: yield* server.syncSeq });
        expect(yield* evicted.settled).toEqual({ _tag: "Evicted", scope: ZERNO });
        expect(yield* successor.settled).toEqual({ _tag: "Evicted", scope: ZERNO });

        const signedOut = yield* client.mutate(rename("t-5", "E"));
        yield* client.signOut;
        expect(yield* signedOut.settled).toEqual({ _tag: "Cancelled" });
      }),
    ));

  test("a settled handle never sees its write still pending", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const client = yield* openClient(server);
        const refused = yield* client.mutate(rename("t-1", "Mine"));
        const afterRefusal = yield* Effect.forkScoped(
          refused.settled.pipe(Effect.andThen(client.status)),
        );
        const request = yield* server.nextMutation;
        yield* request.respond({
          _tag: "Rejected",
          mutationId: refused.mutationId,
          code: "denied",
          message: "No access",
        });
        const status = yield* Fiber.join(afterRefusal);
        expect(status.pendingMutations).toBe(0);
        expect(status.outbox._tag).toBe("Idle");
      }),
    ));

  test("a write replaced by a coalescing write settles at once while an earlier write is held", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const client = yield* openClient(server);

        yield* client.mutate(rename("t-1", "A", true));
        yield* server.nextMutation;
        const replaced = yield* client.mutate(rename("t-1", "B", true));
        const replacement = yield* client.mutate(rename("t-1", "C", true));
        const outcome = yield* Effect.forkScoped(replaced.settled);
        yield* Effect.yieldNow;
        expect(outcome.pollUnsafe()).toEqual(
          Exit.succeed({ _tag: "Superseded", by: replacement.mutationId }),
        );
      }),
    ));

  test("a handle still awaited when its client closes settles Cancelled", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const scope = yield* Scope.make();
        const registry = AtomRegistry.make();
        const client = Context.get(
          yield* Layer.buildWithScope(
            SyncClient.layerMemory({ server, disk: makeMemoryDisk() }).pipe(
              Layer.provide(registryLayer(registry)),
            ),
            scope,
          ),
          SyncClient,
        );
        yield* eventually(Effect.map(client.status, (status) => status.connection === "live"));

        const handle = yield* client.mutate(rename("t-1", "A"));
        const outcome = yield* Effect.forkScoped(handle.awaitObserved);
        yield* server.nextMutation;
        yield* Scope.close(scope, Exit.void);
        expect(yield* Fiber.join(outcome)).toEqual({ _tag: "Cancelled" });
      }),
    ));

  test("a scope eviction settles a write that declares the scope but changes no records", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const client = yield* openClient(server);

        const runAll = yield* client.mutate({
          kind: "drafts.run",
          payload: {},
          patches: [],
          scope: ZERNO,
          after: "scope",
        });
        yield* server.nextMutation;
        yield* server.send({ _tag: "ScopeEvict", scope: ZERNO, syncSeq: yield* server.syncSeq });
        expect(yield* runAll.settled).toEqual({ _tag: "Evicted", scope: ZERNO });
        const status = yield* client.status;
        expect(status.pendingMutations).toBe(0);
        expect(status.outbox._tag).toBe("Idle");
      }),
    ));

  test("awaitObserved claims a rejection so it is published once, marked observed", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const client = yield* openClient(server);
        const rejections = yield* collectRejections(client);

        const awaited = yield* client.mutate(rename("t-1", "Mine"));
        const watching = yield* Effect.forkScoped(awaited.awaitObserved);
        const unattended = yield* client.mutate(rename("t-2", "Background"));
        yield* Effect.yieldNow;

        for (const handle of [awaited, unattended]) {
          const request = yield* server.nextMutation;
          expect(request.envelope.mutationId).toBe(handle.mutationId);
          yield* request.respond({
            _tag: "Rejected",
            mutationId: handle.mutationId,
            code: "denied",
            message: "No access",
          });
        }

        expect((yield* Fiber.join(watching))._tag).toBe("Rejected");
        const published = [yield* Queue.take(rejections), yield* Queue.take(rejections)];
        expect(published.map(({ mutationId, observed }) => [mutationId, observed])).toEqual([
          [awaited.mutationId, true],
          [unattended.mutationId, false],
        ]);
        yield* TestClock.adjust("1 minute");
        expect(yield* Queue.size(rejections)).toBe(0);
      }),
    ));

  test("a subscriber that attaches late receives every rejection published before it", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.handleMutations((envelope) =>
          Effect.succeed({
            _tag: "Rejected" as const,
            mutationId: envelope.mutationId,
            code: "denied",
            message: "No access",
          }),
        );
        const client = yield* openClient(server);
        const refused: Array<MutationId> = [];
        for (let index = 0; index < 40; index += 1) {
          const handle = yield* client.mutate(rename(`t-${index}`, "Refused"));
          yield* handle.settled;
          refused.push(handle.mutationId);
        }

        const rejections = yield* collectRejections(client);
        yield* eventually(Effect.map(Queue.size(rejections), (size) => size >= refused.length));
        const published = yield* Queue.takeAll(rejections);
        expect(published.map((rejection) => rejection.mutationId)).toEqual(refused);
      }),
    ));

  test("outbox health turns Delayed{slow} exactly at the threshold and clears once the write settles", () =>
    runTest(
      Effect.gen(function* () {
        const server = yield* MemorySyncServer.make();
        yield* server.holdMutations;
        const client = yield* openClient(server);
        const health = Effect.map(client.status, (status) => status.outbox);

        expect(yield* health).toEqual({ _tag: "Idle" });
        const handle = yield* client.mutate(rename("t-1", "Slow"));
        const request = yield* server.nextMutation;
        const oldestAt = request.envelope.createdAt;
        expect(yield* health).toEqual({ _tag: "Syncing", pendingCount: 1, oldestAt });

        yield* TestClock.adjust(Duration.toMillis(defaultSlowThreshold) - 1);
        expect((yield* health)._tag).toBe("Syncing");
        yield* TestClock.adjust(1);
        expect(yield* health).toEqual({
          _tag: "Delayed",
          pendingCount: 1,
          oldestAt,
          reason: "slow",
        });

        yield* request.respond({
          _tag: "Applied",
          mutationId: handle.mutationId,
          syncSeq: yield* server.syncSeq,
        });
        yield* handle.settled;
        expect(yield* health).toEqual({ _tag: "Idle" });
      }),
    ));
});
