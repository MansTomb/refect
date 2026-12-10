import { describe, expect, test } from "bun:test";
import {
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  PubSub,
  Scope,
  Semaphore,
  Stream,
} from "effect";
import { AtomRegistry } from "effect/reactivity";
import { TestClock } from "effect/testing";
import { MemorySyncServer } from "../src/client/memory-server";
import {
  coordinationNames,
  layerCoordinated,
  makeMemoryLeaderElection,
  navigatorLocksElection,
  type LeaderElection,
  type LockManagerLike,
  type TabBus,
  type TabMessage,
} from "../src/client/multitab";
import {
  entityRef,
  mutationBytes,
  tabProtocol,
  type MutationRejection,
  type PendingMutation,
  type StoredOutboxEntry,
} from "../src/client/model";
import { SyncClient } from "../src/client/runtime";
import {
  SyncStorage,
  makeMemoryDisk,
  memoryStorage,
  namespaceName,
  type CommitResult,
  type MemoryDisk,
} from "../src/client/storage";
import { SyncTransport } from "../src/client/transport";
import { ClientId, MutationId, ScopeId, type MutationOutcome } from "../src/protocol";
import { eventually, registryLayer, runTest } from "./client-harness";

interface Mail {
  readonly from: string;
  readonly to: string;
  readonly message: TabMessage;
}

type MailRule = (mail: Mail) => boolean;

const makeNetwork = () => {
  const inboxes = new Map<string, PubSub.PubSub<TabMessage>>();
  const held: Array<Mail> = [];
  const sent: Array<Mail> = [];
  const holds: Array<MailRule> = [];
  const drops: Array<MailRule> = [];
  const deliver = (mail: Mail) => {
    const inbox = inboxes.get(mail.to);
    if (inbox !== undefined) PubSub.publishUnsafe(inbox, mail.message);
  };
  const join = (name: string): Effect.Effect<TabBus, never, Scope.Scope> =>
    Effect.gen(function* () {
      const inbox = yield* PubSub.unbounded<TabMessage>();
      yield* Effect.acquireRelease(
        Effect.sync(() => inboxes.set(name, inbox)),
        () => Effect.sync(() => inboxes.delete(name)),
      );
      return {
        post: (message) =>
          Effect.sync(() => {
            for (const to of Array.from(inboxes.keys())) {
              if (to === name) continue;
              const mail: Mail = { from: name, to, message };
              sent.push(mail);
              const drop = drops.findIndex((rule) => rule(mail));
              if (drop !== -1) {
                drops.splice(drop, 1);
                continue;
              }
              if (holds.some((rule) => rule(mail))) held.push(mail);
              else deliver(mail);
            }
          }),
        messages: PubSub.subscribe(inbox),
      };
    });
  return {
    join,
    sent,
    hold: (rule: MailRule) => Effect.sync(() => holds.push(rule)),
    drop: (rule: MailRule) => Effect.sync(() => drops.push(rule)),
    release: Effect.sync(() => {
      holds.length = 0;
      for (const mail of held.splice(0)) deliver(mail);
    }),
  };
};

const changed =
  (from: string, to?: string): MailRule =>
  (mail) =>
    mail.from === from &&
    (to === undefined || mail.to === to) &&
    mail.message._tag === "Outbox" &&
    mail.message.event._tag === "Changed";

interface Tab {
  readonly client: SyncClient["Service"];
  readonly scope: Scope.Closeable;
  readonly rejections: Array<MutationRejection>;
}

const lostCommit: CommitResult = {
  evicted: [],
  evictedScopes: [],
  rejected: [],
  incomplete: false,
  budgetIncomplete: false,
  usedBytes: 0,
  outbox: { rows: [], settled: [] },
};

const crashableStorage = (
  disk: MemoryDisk,
  crashed: () => boolean,
): Layer.Layer<SyncStorage, never> =>
  Layer.effect(
    SyncStorage,
    Effect.map(Effect.service(SyncStorage), (real) =>
      SyncStorage.of({
        ...real,
        commit: (request) => (crashed() ? Effect.succeed(lostCommit) : real.commit(request)),
      }),
    ),
  ).pipe(
    Layer.provide(
      memoryStorage({
        disk,
        namespace: { appNamespace: "app", userId: "u-1", schemaVersion: 1 },
      }),
    ),
    Layer.orDie,
  );

const setup = Effect.fnUntraced(function* () {
  const server = yield* MemorySyncServer.make();
  yield* server.seed([
    { entity: "thread", id: "t-1", scope: ScopeId.make("zerno"), value: "seeded" },
  ]);
  const network = makeNetwork();
  const sharedElection = yield* makeMemoryLeaderElection();
  const disk = makeMemoryDisk();
  const open = Effect.fnUntraced(function* (
    name: string,
    overrides: {
      readonly upstream?: Layer.Layer<SyncTransport>;
      readonly election?: LeaderElection;
      readonly crashed?: () => boolean;
    } = {},
  ) {
    const scope = yield* Scope.make();
    const layer = SyncClient.layerStack({ clientId: ClientId.make(name) }).pipe(
      Layer.provide(
        Layer.mergeAll(
          layerCoordinated({
            bus: network.join(name),
            election: overrides.election ?? sharedElection,
            upstream: overrides.upstream ?? MemorySyncServer.transportLayer(server),
            tabId: name,
          }),
          crashableStorage(disk, overrides.crashed ?? (() => false)),
          registryLayer(AtomRegistry.make()),
        ),
      ),
    );
    const client = Context.get(yield* Layer.buildWithScope(layer, scope), SyncClient);
    const rejections: Array<MutationRejection> = [];
    yield* Effect.forkIn(
      Stream.runForEach(client.rejections, (rejection) =>
        Effect.sync(() => rejections.push(rejection)),
      ),
      scope,
    );
    yield* eventually(
      Effect.map(client.status, (status) => status.connection === "live"),
      { advance: true },
    );
    const tab: Tab = { client, scope, rejections };
    return tab;
  });
  const applyAll = server.handleMutations((envelope) =>
    Effect.map(server.syncSeq, (syncSeq): MutationOutcome => ({
      _tag: "Applied",
      mutationId: envelope.mutationId,
      syncSeq,
    })),
  );
  return { server, network, disk, open, applyAll };
});

const rename = (value: string, coalesceKey?: string) => ({
  kind: "thread.rename",
  payload: { value },
  scope: ScopeId.make("zerno"),
  patches: [
    { _tag: "Upsert" as const, entity: "thread", id: "t-1", scope: ScopeId.make("zerno"), value },
  ],
  ...(coalesceKey === undefined ? {} : { coalesceKey }),
});

const addThread = (id: string) => ({
  kind: "AddThread",
  payload: { id },
  scope: ScopeId.make("zerno"),
  creates: [entityRef("thread", id)],
  patches: [
    { _tag: "Upsert" as const, entity: "thread", id, scope: ScopeId.make("zerno"), value: id },
  ],
});

const reply = (threadId: string, id: string) => ({
  kind: "PostMessage",
  payload: { threadId, id },
  scope: ScopeId.make("zerno"),
  dependsOn: [entityRef("thread", threadId)],
  patches: [
    { _tag: "Upsert" as const, entity: "message", id, scope: ScopeId.make("zerno"), value: id },
  ],
});

const refuse = (mutationId: MutationId): MutationOutcome => ({
  _tag: "Rejected",
  mutationId,
  code: "Forbidden",
  message: "No access",
});

const receivedIds = (server: MemorySyncServer["Service"]) =>
  Effect.map(server.received, (received) => received.map((envelope) => envelope.mutationId));

const pendingIds = (tab: Tab) =>
  Effect.map(tab.client.pending, (pending) => pending.map((entry) => entry.envelope.mutationId));

const within = (check: Effect.Effect<boolean>, seconds = 60) =>
  eventually(check, { advance: true, attempts: seconds * 100 });

describe("shared outbox across tabs", () => {
  test("the leader dispatches a follower write whose broadcast never arrived", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open } = yield* setup();
        yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* network.drop(changed("tab-2"));

        const stranded = yield* follower.client.mutate(rename("from the follower"));

        yield* within(Effect.map(receivedIds(server), (ids) => ids.length === 1));
        expect(yield* receivedIds(server)).toEqual([stranded.mutationId]);
        expect((yield* stranded.settled)._tag).toBe("Applied");
      }),
    ));

  test("a leader write never overtakes an earlier stored write of another tab", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open } = yield* setup();
        const leader = yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* network.drop(changed("tab-2"));

        const earlier = yield* follower.client.mutate(rename("first"));
        const later = yield* leader.client.mutate(rename("second"));

        yield* within(Effect.map(receivedIds(server), (ids) => ids.length === 2));
        expect(yield* receivedIds(server)).toEqual([earlier.mutationId, later.mutationId]);
      }),
    ));

  test("a coalescible write supersedes only an older one in storage order", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open, applyAll } = yield* setup();
        const leader = yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* server.holdMutations;
        const sent = yield* leader.client.mutate(rename("v0", "rename:t-1"));
        const inFlight = yield* server.nextMutation;
        yield* network.hold(changed("tab-2", "tab-1"));

        const older = yield* follower.client.mutate(rename("v1", "rename:t-1"));
        const newer = yield* leader.client.mutate(rename("v2", "rename:t-1"));
        yield* network.release;
        yield* applyAll;
        yield* inFlight.respond({
          _tag: "Applied",
          mutationId: sent.mutationId,
          syncSeq: yield* server.syncSeq,
        });

        expect((yield* newer.settled)._tag).toBe("Applied");
        expect(yield* older.settled).toEqual({ _tag: "Superseded", by: newer.mutationId });
        expect(yield* receivedIds(server)).toEqual([sent.mutationId, newer.mutationId]);
      }),
    ));

  test("a reply written in a third tab never reaches the server before its thread", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open } = yield* setup();
        yield* open("tab-0");
        const creator = yield* open("tab-1");
        const replier = yield* open("tab-2");
        yield* network.hold(changed("tab-1", "tab-0"));

        const thread = yield* creator.client.mutate(addThread("t-new"));
        yield* eventually(
          Effect.map(pendingIds(replier), (ids) => ids.includes(thread.mutationId)),
        );
        const message = yield* replier.client.mutate(reply("t-new", "m-1"));
        yield* within(
          Effect.map(receivedIds(server), (ids) => ids.length > 0),
          5,
        );
        yield* network.release;

        yield* within(Effect.map(receivedIds(server), (ids) => ids.length === 2));
        expect(yield* receivedIds(server)).toEqual([thread.mutationId, message.mutationId]);
      }),
    ));

  test("a refused creation withdraws a dependent stored by another tab the leader had not heard of", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open, applyAll } = yield* setup();
        const leader = yield* open("tab-0");
        const replier = yield* open("tab-1");
        yield* server.holdMutations;
        const thread = yield* leader.client.mutate(addThread("t-new"));
        const refused = yield* server.nextMutation;
        yield* network.hold(changed("tab-1", "tab-0"));

        const message = yield* replier.client.mutate(reply("t-new", "m-1"));
        yield* refused.respond(refuse(thread.mutationId));
        yield* applyAll;
        yield* network.release;

        expect(yield* message.settled).toEqual({
          _tag: "Rejected",
          code: "Forbidden",
          message: "No access",
          causedBy: thread.mutationId,
        });
        yield* TestClock.adjust("5 minutes");
        expect(yield* receivedIds(server)).toEqual([thread.mutationId]);
        expect(leader.rejections.map((rejection) => rejection.mutationId)).toEqual([
          thread.mutationId,
        ]);
      }),
    ));

  test("a tab that missed a refused creation still withdraws the dependent it shows", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open } = yield* setup();
        yield* open("tab-0");
        const creator = yield* open("tab-1");
        const bystander = yield* open("tab-2");
        yield* server.holdMutations;
        yield* network.drop(changed("tab-1", "tab-2"));

        const thread = yield* creator.client.mutate(addThread("t-new"));
        const refused = yield* server.nextMutation;
        yield* network.release;
        const message = yield* creator.client.mutate(reply("t-new", "m-1"));
        yield* eventually(
          Effect.map(pendingIds(bystander), (ids) => ids.includes(message.mutationId)),
        );

        yield* refused.respond(refuse(thread.mutationId));
        yield* within(Effect.map(pendingIds(bystander), (ids) => ids.length === 0));
        expect(
          bystander.rejections.some((rejection) => rejection.mutationId === message.mutationId),
        ).toBe(false);
      }),
    ));

  test("a late broadcast of a refused write never sends or refuses it twice", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open, applyAll } = yield* setup();
        const first = yield* open("tab-1", {
          upstream: Layer.succeed(
            SyncTransport,
            SyncTransport.of({ stream: server.transport.stream, mutate: () => Effect.never }),
          ),
        });
        const second = yield* open("tab-0");
        yield* server.holdMutations;
        yield* network.hold(changed("tab-1", "tab-0"));

        const write = yield* first.client.mutate(rename("refused"));
        yield* Scope.close(first.scope, Exit.void);
        const refused = yield* server.nextMutation;
        yield* refused.respond(refuse(write.mutationId));
        yield* eventually(Effect.map(pendingIds(second), (ids) => ids.length === 0));
        yield* applyAll;
        yield* network.release;

        yield* TestClock.adjust("5 minutes");
        expect(yield* receivedIds(server)).toEqual([write.mutationId]);
        expect(second.rejections.map((rejection) => rejection.mutationId)).toEqual([
          write.mutationId,
        ]);
        expect(yield* pendingIds(second)).toEqual([]);
      }),
    ));

  test("a tab opened before an applied write's mark reached storage never keeps it pending", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const journal = new Map<MutationId, MutationOutcome>();
        yield* server.handleMutations((envelope) =>
          Effect.gen(function* () {
            const known = journal.get(envelope.mutationId);
            if (known !== undefined) return known;
            const delta = yield* server.upsert(
              { entity: "thread", id: "t-1", scope: ScopeId.make("zerno"), value: "applied" },
              { ackMutationId: envelope.mutationId },
            );
            const outcome: MutationOutcome = {
              _tag: "Applied",
              mutationId: envelope.mutationId,
              syncSeq: delta.seq,
            };
            journal.set(envelope.mutationId, outcome);
            return outcome;
          }),
        );
        let crashed = false;
        const first = yield* open("tab-0", { crashed: () => crashed });
        const write = yield* first.client.mutate(rename("applied"));
        expect((yield* write.settled)._tag).toBe("Applied");
        crashed = true;
        yield* Scope.close(first.scope, Exit.void);

        const reopened = yield* open("tab-0b");
        yield* eventually(Effect.map(pendingIds(reopened), (ids) => ids.length === 0));
        const late = yield* open("tab-2");

        yield* within(Effect.map(pendingIds(late), (ids) => ids.length === 0));
        expect(yield* pendingIds(late)).toEqual([]);
      }),
    ));

  test("a promoted tab settles its own write as applied when the leader stored it as landed", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open } = yield* setup();
        const leader = yield* open("tab-0");
        const follower = yield* open("tab-1");
        yield* network.drop(changed("tab-0", "tab-1"));

        const write = yield* follower.client.mutate(rename("landed"));
        yield* eventually(Effect.map(receivedIds(server), (ids) => ids.includes(write.mutationId)));
        yield* TestClock.adjust("150 millis");
        yield* Scope.close(leader.scope, Exit.void);

        expect((yield* write.settled)._tag).toBe("Applied");
      }),
    ));

  test("a follower that missed the refusal broadcast still settles and withdraws its write", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open } = yield* setup();
        yield* open("tab-1");
        const follower = yield* open("tab-0");
        yield* server.holdMutations;
        yield* network.drop(changed("tab-1", "tab-0"));

        const write = yield* follower.client.mutate(rename("refused"));
        const refused = yield* server.nextMutation;
        yield* refused.respond(refuse(write.mutationId));

        yield* within(Effect.map(pendingIds(follower), (ids) => ids.length === 0));
        expect((yield* write.settled)._tag).toBe("Rejected");
      }),
    ));

  test("a follower leaves a retired hub even when the next hub's announcement never reaches it", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open } = yield* setup();
        const leader = yield* open("tab-0");
        yield* open("tab-1");
        const follower = yield* open("tab-2");
        yield* network.drop(
          (mail) => mail.from === "tab-1" && mail.to === "tab-2" && mail.message._tag === "HubUp",
        );

        yield* Scope.close(leader.scope, Exit.void);
        yield* server.upsert({
          entity: "thread",
          id: "t-1",
          scope: ScopeId.make("zerno"),
          value: "after",
        });
        const latest = yield* server.syncSeq;

        yield* within(Effect.map(follower.client.status, (status) => status.syncSeq === latest));
      }),
    ));

  test("a revoked leader stops its in-flight send before another tab may lead", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const lock = yield* Semaphore.make(1);
        const log: Array<string> = [];
        const revokes = new Map<string, Deferred.Deferred<void>>();
        const presence = yield* makeMemoryLeaderElection();
        const election = (name: string): LeaderElection => ({
          attend: presence.attend,
          isPresent: presence.isPresent,
          runAsLeader: (body) =>
            Effect.gen(function* () {
              while (true) {
                const revoke = yield* Deferred.make<void>();
                revokes.set(name, revoke);
                const done = yield* lock.withPermits(1)(
                  Effect.raceFirst(
                    Effect.map(body, (value) => ({ value })),
                    Effect.as(Deferred.await(revoke), undefined),
                  ).pipe(Effect.ensuring(Effect.sync(() => log.push(`released:${name}`)))),
                );
                if (done !== undefined) return done.value;
              }
            }),
        });
        const aborted = yield* Deferred.make<void>();
        const sending = Layer.succeed(
          SyncTransport,
          SyncTransport.of({
            stream: server.transport.stream,
            mutate: () =>
              Effect.sync(() => log.push("send:tab-0")).pipe(
                Effect.andThen(Effect.never),
                Effect.onInterrupt(() =>
                  Deferred.await(aborted).pipe(
                    Effect.andThen(Effect.sync(() => log.push("send-stopped:tab-0"))),
                  ),
                ),
              ),
          }),
        );
        yield* open("tab-0", { upstream: sending, election: election("tab-0") });
        const other = yield* open("tab-1", { election: election("tab-1") });

        yield* other.client.mutate(rename("in flight"));
        yield* eventually(Effect.sync(() => log.includes("send:tab-0")));
        const revoke = revokes.get("tab-0");
        if (revoke !== undefined) yield* Deferred.succeed(revoke, undefined);
        for (let turn = 0; turn < 64; turn += 1) yield* Effect.yieldNow;
        expect(log).not.toContain("released:tab-0");

        yield* Deferred.succeed(aborted, undefined);
        yield* eventually(Effect.sync(() => log.includes("released:tab-0")));
        expect(log.indexOf("send-stopped:tab-0")).toBeGreaterThan(-1);
        expect(log.indexOf("send-stopped:tab-0")).toBeLessThan(log.indexOf("released:tab-0"));
      }),
    ));

  test("a rejection the sending tab observed shows no notice in any tab", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const leader = yield* open("tab-0");
        const sender = yield* open("tab-1");
        yield* server.holdMutations;

        const write = yield* sender.client.mutate(rename("refused"));
        const claiming = yield* Effect.forkChild(write.awaitObserved);
        const refused = yield* server.nextMutation;
        yield* refused.respond(refuse(write.mutationId));
        expect((yield* Fiber.join(claiming))._tag).toBe("Rejected");
        yield* within(Effect.map(pendingIds(leader), (ids) => ids.length === 0));
        yield* TestClock.adjust("1 minute");

        expect(leader.rejections).toEqual([]);
        expect(
          sender.rejections.map(({ mutationId, observed }) => ({ mutationId, observed })),
        ).toEqual([{ mutationId: write.mutationId, observed: true }]);
      }),
    ));

  test("a rejection whose claiming tab closed is still shown once by the leader", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const leader = yield* open("tab-0");
        const sender = yield* open("tab-1");
        yield* server.holdMutations;

        const write = yield* sender.client.mutate(rename("refused"));
        yield* Effect.forkChild(write.awaitObserved);
        const refused = yield* server.nextMutation;
        yield* Scope.close(sender.scope, Exit.void);
        yield* refused.respond(refuse(write.mutationId));
        yield* within(Effect.map(pendingIds(leader), (ids) => ids.length === 0));
        yield* TestClock.adjust("1 minute");

        expect(
          leader.rejections.map(({ mutationId, observed }) => ({ mutationId, observed })),
        ).toEqual([{ mutationId: write.mutationId, observed: false }]);
      }),
    ));

  test("tabs tell each other only that the shared outbox changed", () =>
    runTest(
      Effect.gen(function* () {
        const { server, network, open } = yield* setup();
        const leader = yield* open("tab-0");
        const follower = yield* open("tab-1");
        yield* server.holdMutations;

        const applied = yield* follower.client.mutate(rename("kept"));
        const first = yield* server.nextMutation;
        yield* first.respond({
          _tag: "Applied",
          mutationId: applied.mutationId,
          syncSeq: yield* server.syncSeq,
        });
        const refusedWrite = yield* leader.client.mutate(rename("refused"));
        const second = yield* server.nextMutation;
        yield* second.respond(refuse(refusedWrite.mutationId));
        yield* within(Effect.map(pendingIds(follower), (ids) => ids.length === 0));

        const events = network.sent.flatMap(({ message }) =>
          message._tag === "Outbox" ? [message.event] : [],
        );
        expect(events.length).toBeGreaterThan(0);
        expect(
          events.filter(
            (event) =>
              !(event._tag === "Changed" && Object.keys(event).length === 1) &&
              !(event._tag === "Phase" && Object.keys(event).length === 3),
          ),
        ).toEqual([]);
      }),
    ));

  test("rows another build wrote under a newer protocol are neither sent nor rewritten", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open, disk } = yield* setup();
        const older = storedEntry("m-older-build", 0, undefined);
        const newer = storedEntry("m-newer-build", 1, tabProtocol + 1);
        yield* Effect.sync(() =>
          disk.databases.set(namespaceName(namespace), {
            records: new Map(),
            outbox: new Map([
              [older.mutationId, older],
              [newer.mutationId, newer],
            ]),
            meta: undefined,
          }),
        );

        yield* open("tab-0");
        yield* within(Effect.map(receivedIds(server), (ids) => ids.length > 0));
        yield* TestClock.adjust("5 minutes");

        expect(yield* receivedIds(server)).toEqual([older.mutationId]);
        expect(storedRow(disk, newer.mutationId)).toEqual(newer);
      }),
    ));

  test("a tab of another build holding its leader lock never holds back this build's writes", () =>
    runTest(
      Effect.gen(function* () {
        const { server, open } = yield* setup();
        const locks = makeNamedLocks();
        const name = "refect:u-1";
        yield* Effect.forkChild(
          navigatorLocksElection(previousBuildNames(name), () => locks).runAsLeader(Effect.never),
        );
        yield* eventually(Effect.sync(() => locks.holders().length === 1));

        const tab = yield* open("tab-0", {
          election: navigatorLocksElection(coordinationNames(name).election, () => locks),
        });
        const write = yield* tab.client.mutate(rename("after deploy"));

        expect((yield* write.settled)._tag).toBe("Applied");
        expect(yield* receivedIds(server)).toEqual([write.mutationId]);
      }),
    ));
});

const namespace = { appNamespace: "app", userId: "u-1", schemaVersion: 1 };

const storedRow = (disk: MemoryDisk, mutationId: MutationId) =>
  disk.databases.get(namespaceName(namespace))?.outbox.get(mutationId);

const storedEntry = (
  id: string,
  order: number,
  protocol: number | undefined,
): StoredOutboxEntry => {
  const mutationId = MutationId.make(id);
  const mutation: PendingMutation = {
    envelope: {
      mutationId,
      clientId: ClientId.make("other-build"),
      kind: "thread.rename",
      payload: { value: id },
      createdAt: 0,
    },
    patches: [],
    scope: ScopeId.make("zerno"),
  };
  return {
    mutationId,
    order,
    bytes: mutationBytes(mutation),
    mutation,
    state: { _tag: "Queued" },
    ...(protocol === undefined ? {} : { protocol }),
  };
};

const previousBuildNames = (name: string) => ({
  leader: `${name}:leader`,
  presence: `${name}:tab:`,
});

const makeNamedLocks = () => {
  const waiting = new Map<string, Array<() => void>>();
  const holders = new Set<string>();
  const locks: LockManagerLike = {
    query: () => Promise.resolve({ held: Array.from(holders, (held) => ({ name: held })) }),
    request: (lockName, { signal }, callback) =>
      new Promise((resolve, reject) => {
        const queue = waiting.get(lockName) ?? [];
        waiting.set(lockName, queue);
        const grant = () => {
          holders.add(lockName);
          void callback().finally(() => {
            holders.delete(lockName);
            resolve(undefined);
            queue.shift()?.();
          });
        };
        signal.addEventListener("abort", () => {
          const index = queue.indexOf(grant);
          if (index < 0) return;
          queue.splice(index, 1);
          reject(new Error("AbortError"));
        });
        if (holders.has(lockName)) queue.push(grant);
        else grant();
      }),
  };
  return { ...locks, holders: () => Array.from(holders) };
};
