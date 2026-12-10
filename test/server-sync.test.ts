import { describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SqliteClient } from "@effect/sql-sqlite-bun";
import { Deferred, Effect, Exit, Fiber, Stream } from "effect";
import { Reactivity } from "effect/reactivity";
import { SqlClient } from "effect/sql";
import {
  MutationId,
  SyncSeq,
  SyncStreamId,
  scopeId,
  syncSeqZero,
  type ScopeId,
  type SyncBootstrap,
  type SyncPacket,
} from "../src/protocol";
import { SyncAccessRevoked, SyncLog, makeSyncHub, type VisibilityPolicy } from "../src/server";
import { makeSqliteSyncLog } from "../src/server/sqlite";
import { syncLogBackends } from "./sync-log-backends";

const PROJ_1 = scopeId("repo", "proj-1");
const ZERNO = scopeId("repo", "zerno");
const SCOPE_A = scopeId("repo", "scope-a");
const SCOPE_B = scopeId("repo", "scope-b");

interface Viewer {
  readonly id: string;
  readonly scopes: ReadonlySet<ScopeId>;
}

const makePolicy = (
  records: ReadonlyArray<{ entity: string; id: string; scope: ScopeId | null; value: unknown }>,
): VisibilityPolicy<Viewer> => ({
  viewerId: (viewer) => viewer.id,
  canAccessScope: (viewer, scope) => Effect.succeed(viewer.scopes.has(scope)),
  canSee: (viewer, row) =>
    Effect.sync(() => {
      if (row.scope !== null && !viewer.scopes.has(row.scope)) return "hidden";
      if (row.ownerId !== null && row.ownerId !== viewer.id) return "hidden";
      return "visible";
    }),
  bootstrap: (_viewer, syncSeq) =>
    Effect.succeed({
      syncSeq,
      schemaVersion: 1,
      records: records
        .filter((record) => record.scope === null)
        .map((record) => ({ ...record, updatedAt: 1 })),
      serverTime: 1,
    } satisfies SyncBootstrap),
  hydrateScope: (_viewer, scope) =>
    Effect.succeed(
      records
        .filter((record) => record.scope === scope)
        .map((record) => ({ ...record, updatedAt: 1 })),
    ),
});

for (const backend of syncLogBackends) {
  const makeLayer = (budget?: { maxRows: number; maxAgeMs: number; compactEveryWrites: number }) =>
    backend.layer(budget === undefined ? {} : { budget });

  describe(`SyncLog & SyncHub on ${backend.name}`, () => {
    test("rolls back sync_log append and publishes nothing when transaction fails", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const log = yield* SyncLog;
          const sql = yield* SqlClient.SqlClient;
          yield* sql`CREATE TABLE items (id TEXT PRIMARY KEY)`;

          const hub = yield* makeSyncHub(makePolicy([]));

          const failed = yield* hub
            .withTransaction((record) =>
              Effect.gen(function* () {
                yield* sql`INSERT INTO items (id) VALUES ('a')`;
                yield* record([
                  {
                    entity: "item",
                    id: "a",
                    scope: PROJ_1,
                    op: "upsert",
                    ownerId: null,
                    value: { name: "A" },
                  },
                ]);
                return yield* Effect.fail("boom");
              }),
            )
            .pipe(Effect.exit);

          const stats = yield* log.stats;
          return { failed: Exit.isFailure(failed), stats };
        }).pipe(Effect.provide(makeLayer())),
      );

      expect(result.failed).toBe(true);
      expect(result.stats.count).toBe(0);
      expect(result.stats.lastSeq).toBe(syncSeqZero);
    });

    test("enforces maxRows cap, advances floorSeq, and triggers Reset for lagging clients", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const log = yield* SyncLog;

          const entries = Array.from({ length: 30 }, (_, index) => ({
            entity: "thread",
            id: `t-${index}`,
            scope: ZERNO,
            op: "upsert" as const,
            ownerId: null,
            value: { n: index },
          }));
          yield* log.append(entries);
          yield* log.compact({ ackRetentionMs: 0 });
          const stats = yield* log.stats;

          const viewer: Viewer = { id: "u1", scopes: new Set([ZERNO]) };
          const hub = yield* makeSyncHub(
            makePolicy([{ entity: "thread", id: "t-29", scope: ZERNO, value: { n: 29 } }]),
          );

          const lagging = yield* hub
            .streamFor(viewer, SyncSeq.make(5))
            .pipe(Stream.take(1), Stream.runCollect);
          const caughtUp = yield* hub
            .streamFor(viewer, stats.floorSeq, {
              activeScopes: [{ scope: ZERNO, sinceSeq: stats.floorSeq }],
            })
            .pipe(Stream.take(1), Stream.runCollect);

          return {
            stats,
            laggingPacket: lagging[0],
            caughtUpPacket: caughtUp[0],
          };
        }).pipe(
          Effect.provide(
            makeLayer({
              maxRows: 10,
              maxAgeMs: 7 * 24 * 60 * 60 * 1000,
              compactEveryWrites: 1000,
            }),
          ),
        ),
      );

      expect(result.stats.count).toBeLessThanOrEqual(10);
      expect(result.stats.floorSeq).toBe(SyncSeq.make(20));
      expect(result.laggingPacket?._tag).toBe("Reset");
      expect(result.caughtUpPacket?._tag).toBe("DeltaBatch");
      if (result.caughtUpPacket?._tag === "DeltaBatch") {
        expect(result.caughtUpPacket.deltas.length).toBe(10);
      }
    });

    test("filters private owner rows, streams one transaction atomically, and terminates on revocation", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const hub = yield* makeSyncHub(makePolicy([]));

          const alice: Viewer = { id: "alice", scopes: new Set([ZERNO]) };
          const bob: Viewer = { id: "bob", scopes: new Set([ZERNO]) };

          const alicePackets: Array<SyncPacket> = [];
          const bobPackets: Array<SyncPacket> = [];
          const aliceReady = yield* Deferred.make<void>();
          const bobReady = yield* Deferred.make<void>();
          const aliceSawShared = yield* Deferred.make<void>();
          const bobSawEvict = yield* Deferred.make<void>();

          const aliceFiber = yield* hub
            .streamFor(alice, syncSeqZero, {
              activeScopes: [{ scope: ZERNO, sinceSeq: syncSeqZero }],
            })
            .pipe(
              Stream.tap((packet) => {
                alicePackets.push(packet);
                if (packet._tag === "ScopeHydrate" && packet.scope === ZERNO) {
                  return Deferred.succeed(aliceReady, undefined);
                }
                if (
                  packet._tag === "DeltaBatch" &&
                  packet.deltas.some((d) => d.id === "shared-1")
                ) {
                  return Deferred.succeed(aliceSawShared, undefined);
                }
                return Effect.void;
              }),
              Stream.runDrain,
              Effect.exit,
              Effect.forkChild,
            );

          const bobFiber = yield* hub
            .streamFor(bob, syncSeqZero, {
              activeScopes: [{ scope: ZERNO, sinceSeq: syncSeqZero }],
            })
            .pipe(
              Stream.tap((packet) => {
                bobPackets.push(packet);
                if (packet._tag === "ScopeHydrate" && packet.scope === ZERNO) {
                  return Deferred.succeed(bobReady, undefined);
                }
                if (packet._tag === "ScopeEvict" && packet.scope === ZERNO) {
                  return Deferred.succeed(bobSawEvict, undefined);
                }
                return Effect.void;
              }),
              Stream.runDrain,
              Effect.exit,
              Effect.forkChild,
            );

          yield* Deferred.await(aliceReady);
          yield* Deferred.await(bobReady);

          const mutId = MutationId.make("m-1");
          yield* hub.withTransaction((record) =>
            record([
              {
                entity: "thread",
                id: "local-1",
                scope: ZERNO,
                op: "upsert",
                ownerId: "alice",
                value: { secret: true },
                ackMutationId: mutId,
              },
              {
                entity: "thread",
                id: "shared-1",
                scope: ZERNO,
                op: "upsert",
                ownerId: null,
                value: { title: "Public" },
              },
            ]),
          );

          yield* Deferred.await(aliceSawShared);
          yield* hub.revokeScope("bob", ZERNO);
          yield* Deferred.await(bobSawEvict);
          yield* hub.revokeViewer("bob", "session-ended");

          const bobExit = yield* Fiber.join(bobFiber);
          yield* Fiber.interrupt(aliceFiber);

          return { alicePackets, bobPackets, bobExit };
        }).pipe(Effect.provide(makeLayer())),
      );

      const aliceLive = result.alicePackets.filter(
        (p) => p._tag !== "Bootstrap" && p._tag !== "ScopeHydrate",
      );
      expect(aliceLive.map((p) => p._tag)).toEqual(["DeltaBatch"]);
      const aliceDeltaIds = aliceLive
        .flatMap((p) => (p._tag === "DeltaBatch" ? p.deltas : []))
        .map((d) => [d.id, d.ackMutationId]);
      const bobDeltaIds = result.bobPackets
        .filter((p): p is Extract<SyncPacket, { _tag: "Delta" }> => p._tag === "Delta")
        .map((p) => p.delta.id);

      expect(aliceDeltaIds).toEqual([
        ["local-1", MutationId.make("m-1")],
        ["shared-1", null],
      ]);
      expect(bobDeltaIds).toEqual(["shared-1"]);
      expect(result.bobPackets.some((p) => p._tag === "ScopeEvict" && p.scope === ZERNO)).toBe(
        true,
      );
      expect(Exit.isFailure(result.bobExit)).toBe(true);
      if (Exit.isFailure(result.bobExit)) {
        expect(String(result.bobExit.cause)).toContain("SyncAccessRevoked");
      }
      expect(SyncAccessRevoked).toBeDefined();
    });

    test("nested savepoint rollback never leaks rolled-back rows and offline revokeScope replays ScopeEvict", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const log = yield* SyncLog;
          const sql = yield* SqlClient.SqlClient;
          const hub = yield* makeSyncHub(makePolicy([]));

          yield* sql.withTransaction(
            Effect.gen(function* () {
              yield* sql
                .withTransaction(
                  Effect.gen(function* () {
                    yield* log.append([
                      {
                        entity: "thread",
                        id: "rolled-back",
                        scope: ZERNO,
                        op: "upsert",
                        ownerId: null,
                        value: { bad: true },
                      },
                    ]);
                    return yield* Effect.fail("abort-inner");
                  }),
                )
                .pipe(Effect.ignore);
              yield* log.append([
                {
                  entity: "thread",
                  id: "committed",
                  scope: ZERNO,
                  op: "upsert",
                  ownerId: null,
                  value: { ok: true },
                },
              ]);
            }),
          );

          const bob: Viewer = { id: "bob", scopes: new Set([ZERNO]) };
          const seqBeforeRevoke = yield* log.currentSeq;
          yield* hub.revokeScope("bob", ZERNO);
          yield* log.append([
            {
              entity: "thread",
              id: "after-revoke",
              scope: ZERNO,
              op: "upsert",
              ownerId: null,
              value: { secret: true },
            },
          ]);

          const replayed = yield* hub
            .streamFor(bob, seqBeforeRevoke)
            .pipe(Stream.take(1), Stream.runCollect);

          const all = yield* log.readSince(syncSeqZero);
          return { replayed, all };
        }).pipe(Effect.provide(makeLayer())),
      );

      expect(result.all._tag).toBe("Rows");
      if (result.all._tag === "Rows") {
        expect(result.all.rows.some((r) => r.id === "rolled-back")).toBe(false);
        expect(result.all.rows.some((r) => r.id === "committed")).toBe(true);
      }
      expect(result.replayed[0]?._tag).toBe("ScopeEvict");
    });

    test("revocation while bootstrap is pending aborts without emitting snapshot", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const gate = yield* Deferred.make<void>();
          const started = yield* Deferred.make<void>();
          const hub = yield* makeSyncHub({
            ...makePolicy([]),
            bootstrap: (_viewer, syncSeq) =>
              Effect.gen(function* () {
                yield* Deferred.succeed(started, undefined);
                yield* Deferred.await(gate);
                return {
                  syncSeq,
                  schemaVersion: 1,
                  records: [
                    { entity: "secret", id: "1", scope: null, value: "leak", updatedAt: 1 },
                  ],
                  serverTime: 1,
                } satisfies SyncBootstrap;
              }),
          });

          const seen: Array<SyncPacket> = [];
          const fiber = yield* hub.streamFor({ id: "bob", scopes: new Set() }, syncSeqZero).pipe(
            Stream.tap((packet) => {
              seen.push(packet);
              return Effect.void;
            }),
            Stream.runDrain,
            Effect.exit,
            Effect.forkChild,
          );

          yield* Deferred.await(started);
          yield* hub.revokeViewer("bob", "kicked");
          const exit = yield* Fiber.join(fiber);
          yield* Deferred.succeed(gate, undefined);
          return { seen, exit };
        }).pipe(Effect.provide(makeLayer())),
      );

      expect(result.seen.length).toBe(0);
      expect(Exit.isFailure(result.exit)).toBe(true);
    });

    test("a compaction Reset unmutes a scope whose re-grant row was compacted away", async () => {
      const packets = await Effect.runPromise(
        Effect.gen(function* () {
          const log = yield* SyncLog;
          const sql = yield* SqlClient.SqlClient;
          const hub = yield* makeSyncHub(makePolicy([]));
          const bob: Viewer = { id: "bob", scopes: new Set([ZERNO]) };
          const seen: Array<SyncPacket> = [];
          const ready = yield* Deferred.make<void>();
          const evicted = yield* Deferred.make<void>();
          const reset = yield* Deferred.make<void>();
          const delivered = yield* Deferred.make<void>();

          const fiber = yield* hub
            .streamFor(bob, syncSeqZero, {
              activeScopes: [{ scope: ZERNO, sinceSeq: syncSeqZero }],
            })
            .pipe(
              Stream.tap((packet) => {
                seen.push(packet);
                if (packet._tag === "ScopeHydrate" && packet.scope === ZERNO) {
                  return Deferred.succeed(ready, undefined);
                }
                if (packet._tag === "ScopeEvict") return Deferred.succeed(evicted, undefined);
                if (packet._tag === "Reset") return Deferred.succeed(reset, undefined);
                if (packet._tag === "Delta" && packet.delta.id === "after-reset") {
                  return Deferred.succeed(delivered, undefined);
                }
                return Effect.void;
              }),
              Stream.runDrain,
              Effect.forkChild,
            );

          yield* Deferred.await(ready);
          yield* hub.revokeScope("bob", ZERNO);
          yield* Deferred.await(evicted);
          yield* sql.withTransaction(
            Effect.gen(function* () {
              yield* hub.grantScope("bob", ZERNO);
              yield* log.append(
                Array.from({ length: 12 }, (_, index) => ({
                  entity: "filler",
                  id: `f-${index}`,
                  scope: null,
                  op: "upsert" as const,
                  ownerId: null,
                  value: index,
                })),
              );
              yield* log.compact({ ackRetentionMs: 0 });
            }),
          );
          yield* Deferred.await(reset);
          yield* log.append([
            {
              entity: "thread",
              id: "after-reset",
              scope: ZERNO,
              op: "upsert",
              ownerId: null,
              value: { visible: true },
            },
          ]);
          yield* Deferred.await(delivered);
          yield* Fiber.interrupt(fiber);
          return seen.map((packet) => packet._tag);
        }).pipe(
          Effect.provide(
            makeLayer({ maxRows: 5, maxAgeMs: 7 * 24 * 60 * 60 * 1000, compactEveryWrites: 1000 }),
          ),
        ),
      );

      expect(packets).toEqual([
        "Bootstrap",
        "ScopeHydrate",
        "ScopeEvict",
        "Reset",
        "ScopeHydrate",
        "Delta",
      ]);
    });

    test("initial activeScopes hydrate after Bootstrap and abort on viewer revocation", async () => {
      const bgStarted = await Effect.runPromise(Deferred.make<void>());
      const bgHold = await Effect.runPromise(Deferred.make<void>());
      const revokeResult = await Effect.runPromise(
        Effect.gen(function* () {
          const policy: VisibilityPolicy<Viewer> = {
            viewerId: (viewer) => viewer.id,
            canSee: () => Effect.succeed("visible"),
            bootstrap: (_viewer, syncSeq) =>
              Effect.succeed({
                syncSeq,
                schemaVersion: 1,
                records: [{ entity: "account", id: "self", scope: null, value: {}, updatedAt: 1 }],
                serverTime: 1,
              }),
            hydrateScope: (_viewer, scope) =>
              Deferred.succeed(bgStarted, undefined).pipe(
                Effect.andThen(Deferred.await(bgHold)),
                Effect.as([{ entity: "thread", id: `t-${scope}`, scope, value: {}, updatedAt: 1 }]),
              ),
          };
          const hub = yield* makeSyncHub(policy);
          const bob: Viewer = { id: "bob", scopes: new Set([SCOPE_A, SCOPE_B]) };
          const seen: Array<SyncPacket> = [];
          const fiber = yield* hub
            .streamFor(bob, syncSeqZero, {
              activeScopes: [
                { scope: SCOPE_A, sinceSeq: syncSeqZero },
                { scope: SCOPE_B, sinceSeq: syncSeqZero },
              ],
            })
            .pipe(
              Stream.tap((packet) =>
                Effect.sync(() => {
                  seen.push(packet);
                }),
              ),
              Stream.runDrain,
              Effect.exit,
              Effect.forkChild,
            );

          yield* Deferred.await(bgStarted);
          yield* hub.revokeViewer("bob", "revoked-during-bg");
          const exit = yield* Fiber.join(fiber);
          yield* Deferred.succeed(bgHold, undefined);
          return { seen, exit };
        }).pipe(Effect.provide(makeLayer())),
      );

      expect(revokeResult.seen.map((packet) => packet._tag)).toEqual(["Bootstrap"]);
      expect(Exit.isFailure(revokeResult.exit)).toBe(true);
      if (Exit.isFailure(revokeResult.exit)) {
        expect(String(revokeResult.exit.cause)).toContain("SyncAccessRevoked");
      }
    });

    test("dynamic stream subscribes/unsubscribes scopes and prefetchScope returns ScopeHydrate or ScopeDeltas", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const log = yield* SyncLog;
          const hub = yield* makeSyncHub(
            makePolicy([
              { entity: "account", id: "self", scope: null, value: { name: "Alice" } },
              { entity: "thread", id: "t-a", scope: SCOPE_A, value: { title: "A" } },
              { entity: "thread", id: "t-b", scope: SCOPE_B, value: { title: "B" } },
            ]),
          );
          const alice: Viewer = { id: "alice", scopes: new Set([SCOPE_A, SCOPE_B]) };
          const streamId = SyncStreamId.make("stream-1");

          const seen: Array<SyncPacket> = [];
          const ready = yield* Deferred.make<void>();
          const hydratedA = yield* Deferred.make<void>();
          const sawDeltaA = yield* Deferred.make<void>();

          const fiber = yield* hub
            .streamFor(alice, syncSeqZero, { streamId, activeScopes: [] })
            .pipe(
              Stream.tap((packet) => {
                seen.push(packet);
                if (packet._tag === "Bootstrap") return Deferred.succeed(ready, undefined);
                if (packet._tag === "ScopeHydrate" && packet.scope === SCOPE_A) {
                  return Deferred.succeed(hydratedA, undefined);
                }
                if (packet._tag === "Delta" && packet.delta.id === "t-a-live") {
                  return Deferred.succeed(sawDeltaA, undefined);
                }
                return Effect.void;
              }),
              Stream.runDrain,
              Effect.forkChild,
            );

          yield* Deferred.await(ready);
          yield* hub.subscribeScope(alice, streamId, SCOPE_A, syncSeqZero);
          yield* Deferred.await(hydratedA);

          yield* log.append([
            {
              entity: "thread",
              id: "t-b-ignored",
              scope: SCOPE_B,
              op: "upsert",
              ownerId: null,
              value: { title: "B live" },
            },
            {
              entity: "thread",
              id: "t-a-live",
              scope: SCOPE_A,
              op: "upsert",
              ownerId: null,
              value: { title: "A live" },
            },
          ]);
          yield* Deferred.await(sawDeltaA);

          yield* hub.unsubscribeScope(alice, streamId, SCOPE_A);

          const coldPrefetch = yield* hub.prefetchScope(alice, SCOPE_B, syncSeqZero);
          const upToDatePrefetch = yield* hub.prefetchScope(alice, SCOPE_B, coldPrefetch.syncSeq);
          yield* log.append([
            {
              entity: "thread",
              id: "t-b-next",
              scope: SCOPE_B,
              op: "upsert",
              ownerId: null,
              value: { title: "B next" },
            },
          ]);
          const deltaPrefetch = yield* hub.prefetchScope(alice, SCOPE_B, coldPrefetch.syncSeq);

          yield* Fiber.interrupt(fiber);
          return { seen, coldPrefetch, upToDatePrefetch, deltaPrefetch };
        }).pipe(Effect.provide(makeLayer())),
      );

      const bootstrap = result.seen[0];
      expect(bootstrap?._tag).toBe("Bootstrap");
      if (bootstrap?._tag === "Bootstrap") {
        expect(bootstrap.snapshot.records.map((r) => r.id)).toEqual(["self"]);
      }
      expect(result.seen.some((p) => p._tag === "Delta" && p.delta.id === "t-b-ignored")).toBe(
        false,
      );
      expect(result.coldPrefetch._tag).toBe("ScopeHydrate");
      expect(result.upToDatePrefetch).toMatchObject({ _tag: "ScopeDeltas", deltas: [] });
      expect(result.deltaPrefetch._tag).toBe("ScopeDeltas");
      if (result.deltaPrefetch._tag === "ScopeDeltas") {
        expect(result.deltaPrefetch.deltas.map((d) => d.id)).toEqual(["t-b-next"]);
      }
    });

    test("replays legacy unprefixed sync_log rows and scope control rows as repo:<id>", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const log = yield* SyncLog;
          const sql = yield* SqlClient.SqlClient;
          const hub = yield* makeSyncHub(makePolicy([]));

          yield* sql`
          INSERT INTO sync_log (entity, entity_id, scope, op, owner_id, payload_json, ack_mutation_id, at)
          VALUES ('thread', 'legacy-t1', 'proj-1', 'upsert', NULL, '{"title":"Legacy"}', NULL, 10)
        `;
          yield* sql`
          INSERT INTO sync_log (entity, entity_id, scope, op, owner_id, payload_json, ack_mutation_id, at)
          VALUES ('__sync_scope', 'proj-1', NULL, 'delete', 'bob', NULL, NULL, 11)
        `;
          yield* sql`UPDATE sync_log_meta SET last_seq = 2 WHERE id = 1`;

          const all = yield* log.readSince(syncSeqZero);
          const scoped = yield* log.readScopeSince(PROJ_1, syncSeqZero);
          const bob: Viewer = { id: "bob", scopes: new Set([PROJ_1]) };
          const replayed = yield* hub
            .streamFor(bob, SyncSeq.make(1), {
              activeScopes: [{ scope: PROJ_1, sinceSeq: SyncSeq.make(1) }],
            })
            .pipe(Stream.take(1), Stream.runCollect);

          return { all, scoped, replayed };
        }).pipe(Effect.provide(makeLayer())),
      );

      expect(result.all._tag).toBe("Rows");
      if (result.all._tag === "Rows") {
        expect(result.all.rows[0]?.scope).toBe(PROJ_1);
      }
      expect(result.scoped._tag).toBe("Rows");
      if (result.scoped._tag === "Rows") {
        expect(result.scoped.rows.map((r) => [r.id, r.scope])).toEqual([["legacy-t1", PROJ_1]]);
      }
      expect(result.replayed[0]).toMatchObject({ _tag: "ScopeEvict", scope: PROJ_1 });
    });

    test("finishes scope catch-up before forwarding live repo rows on reconnect and dynamic subscribeScope", async () => {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const log = yield* SyncLog;
          const hydrateStarted = yield* Deferred.make<void>();
          const releaseHydrate = yield* Deferred.make<void>();
          const policy: VisibilityPolicy<Viewer> = {
            ...makePolicy([{ entity: "thread", id: "t-b-seed", scope: SCOPE_B, value: { v: 0 } }]),
            hydrateScope: (viewer, scope) =>
              scope === SCOPE_B
                ? Deferred.succeed(hydrateStarted, undefined).pipe(
                    Effect.andThen(Deferred.await(releaseHydrate)),
                    Effect.as([
                      {
                        entity: "thread",
                        id: "t-b-seed",
                        scope,
                        value: { v: 0 },
                        updatedAt: 1,
                      },
                    ]),
                  )
                : makePolicy([]).hydrateScope(viewer, scope),
          };
          const hub = yield* makeSyncHub(policy);
          const alice: Viewer = { id: "alice", scopes: new Set([SCOPE_A, SCOPE_B]) };

          yield* log.append([
            {
              entity: "account",
              id: "self",
              scope: null,
              op: "upsert",
              ownerId: null,
              value: { n: 1 },
            },
            {
              entity: "thread",
              id: "t-a-missed",
              scope: SCOPE_A,
              op: "upsert",
              ownerId: null,
              value: { n: 2 },
            },
            {
              entity: "account",
              id: "self",
              scope: null,
              op: "upsert",
              ownerId: null,
              value: { n: 3 },
            },
            {
              entity: "thread",
              id: "t-a-new",
              scope: SCOPE_A,
              op: "upsert",
              ownerId: null,
              value: { n: 4 },
            },
            {
              entity: "account",
              id: "self",
              scope: null,
              op: "upsert",
              ownerId: null,
              value: { n: 5 },
            },
          ]);

          const streamId = SyncStreamId.make("reconnect-ordered");
          const reconnectPackets: Array<SyncPacket> = [];
          const caughtUpA = yield* Deferred.make<void>();
          const sawLiveB = yield* Deferred.make<void>();

          const fiber = yield* hub
            .streamFor(alice, SyncSeq.make(3), {
              streamId,
              activeScopes: [{ scope: SCOPE_A, sinceSeq: SyncSeq.make(1) }],
            })
            .pipe(
              Stream.tap((packet) => {
                reconnectPackets.push(packet);
                if (packet._tag === "ScopeDeltas" && packet.scope === SCOPE_A) {
                  return Deferred.succeed(caughtUpA, undefined);
                }
                if (packet._tag === "Delta" && packet.delta.id === "t-b-live") {
                  return Deferred.succeed(sawLiveB, undefined);
                }
                return Effect.void;
              }),
              Stream.runDrain,
              Effect.forkChild,
            );

          yield* Deferred.await(caughtUpA);

          const subFiber = yield* hub
            .subscribeScope(alice, streamId, SCOPE_B, syncSeqZero)
            .pipe(Effect.forkChild);
          yield* Deferred.await(hydrateStarted);
          yield* log.append([
            {
              entity: "thread",
              id: "t-b-live",
              scope: SCOPE_B,
              op: "upsert",
              ownerId: null,
              value: { live: true },
            },
          ]);
          for (let i = 0; i < 20; i += 1) yield* Effect.yieldNow;
          const beforeRelease = [...reconnectPackets];
          yield* Deferred.succeed(releaseHydrate, undefined);
          yield* Fiber.join(subFiber);
          yield* Deferred.await(sawLiveB);
          yield* Fiber.interrupt(fiber);

          return { reconnectPackets, beforeRelease };
        }).pipe(Effect.provide(makeLayer())),
      );

      const first = result.reconnectPackets[0];
      const second = result.reconnectPackets[1];
      expect(first?._tag).toBe("DeltaBatch");
      if (first?._tag === "DeltaBatch") {
        expect(first.deltas.map((d) => d.id)).toEqual(["self"]);
      }
      expect(second?._tag).toBe("ScopeDeltas");
      if (second?._tag === "ScopeDeltas") {
        expect(second.deltas.map((d) => d.id)).toEqual(["t-a-missed", "t-a-new"]);
      }
      expect(
        result.beforeRelease.some((p) => p._tag === "Delta" && p.delta.id === "t-b-live"),
      ).toBe(false);
      const bHydrateIndex = result.reconnectPackets.findIndex(
        (p) => p._tag === "ScopeHydrate" && p.scope === SCOPE_B,
      );
      const bLiveIndex = result.reconnectPackets.findIndex(
        (p) => p._tag === "Delta" && p.delta.id === "t-b-live",
      );
      expect(bHydrateIndex).toBeGreaterThan(-1);
      expect(bLiveIndex).toBeGreaterThan(bHydrateIndex);
    });

    test("compaction Reset fully hydrates dynamically acquired authorized scopes and skips unsubscribed ones", async () => {
      const packets = await Effect.runPromise(
        Effect.gen(function* () {
          const log = yield* SyncLog;
          const sql = yield* SqlClient.SqlClient;
          const allowed = new Set<ScopeId>([SCOPE_A, SCOPE_B]);
          const hub = yield* makeSyncHub({
            ...makePolicy([
              { entity: "thread", id: "t-a", scope: SCOPE_A, value: { name: "A" } },
              { entity: "thread", id: "t-b", scope: SCOPE_B, value: { name: "B" } },
              { entity: "thread", id: "t-z", scope: ZERNO, value: { name: "Z" } },
            ]),
            canAccessScope: (_viewer, scope) => Effect.succeed(allowed.has(scope)),
          });
          const viewer: Viewer = { id: "alice", scopes: allowed };
          const streamId = SyncStreamId.make("reset-dynamic");
          const seen: Array<SyncPacket> = [];
          const hydratedA = yield* Deferred.make<void>();
          const hydratedB = yield* Deferred.make<void>();
          const resetHydratedB = yield* Deferred.make<void>();
          let sawReset = false;

          const fiber = yield* hub
            .streamFor(viewer, syncSeqZero, {
              streamId,
              activeScopes: [{ scope: SCOPE_A, sinceSeq: syncSeqZero }],
            })
            .pipe(
              Stream.tap((packet) => {
                seen.push(packet);
                if (packet._tag === "Reset") sawReset = true;
                if (packet._tag === "ScopeHydrate" && packet.scope === SCOPE_A) {
                  return Deferred.succeed(hydratedA, undefined);
                }
                if (packet._tag === "ScopeHydrate" && packet.scope === SCOPE_B) {
                  return sawReset
                    ? Deferred.succeed(resetHydratedB, undefined)
                    : Deferred.succeed(hydratedB, undefined);
                }
                return Effect.void;
              }),
              Stream.runDrain,
              Effect.forkChild,
            );

          yield* Deferred.await(hydratedA);
          yield* hub.unsubscribeScope(viewer, streamId, SCOPE_A);
          yield* hub.subscribeScope(viewer, streamId, SCOPE_B, syncSeqZero);
          yield* Deferred.await(hydratedB);

          yield* sql.withTransaction(
            Effect.gen(function* () {
              yield* log.append(
                Array.from({ length: 12 }, (_, index) => ({
                  entity: "filler",
                  id: `f-${index}`,
                  scope: null,
                  op: "upsert" as const,
                  ownerId: null,
                  value: index,
                })),
              );
              yield* log.compact({ ackRetentionMs: 0 });
            }),
          );

          yield* Deferred.await(resetHydratedB);
          for (let i = 0; i < 10; i += 1) yield* Effect.yieldNow;
          yield* Fiber.interrupt(fiber);
          return seen;
        }).pipe(
          Effect.provide(
            makeLayer({ maxRows: 4, maxAgeMs: 7 * 24 * 60 * 60 * 1000, compactEveryWrites: 1000 }),
          ),
        ),
      );

      const resetIndex = packets.findIndex((p) => p._tag === "Reset");
      expect(resetIndex).toBeGreaterThan(-1);
      const afterReset = packets.slice(resetIndex + 1);
      expect(afterReset).toHaveLength(1);
      expect(afterReset[0]).toMatchObject({
        _tag: "ScopeHydrate",
        scope: SCOPE_B,
        records: [{ id: "t-b", scope: SCOPE_B }],
      });
    });
  });
}

describe("SyncLog on SQLite", () => {
  test("SyncLog.readSince executes on readSql in one consistent read-only snapshot while a writer commits concurrently", async () => {
    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const dir = yield* Effect.acquireRelease(
            Effect.promise(() => mkdtemp(join(tmpdir(), "refect-readsql-"))),
            (path) => Effect.promise(() => rm(path, { recursive: true, force: true })),
          );
          const file = join(dir, "sync.sqlite");
          const writer = yield* SqliteClient.make({ filename: file, disableWAL: false });
          yield* writer`PRAGMA synchronous = NORMAL`;
          const reader = yield* SqliteClient.make({ filename: file, readonly: true });
          yield* reader`PRAGMA query_only = ON`;

          const metaRead = yield* Deferred.make<void>();
          const writerCommitted = yield* Deferred.make<void>();
          let pauseAfterMeta = false;
          let readerCalls = 0;

          const pausedReader = new Proxy(reader, {
            apply(target, thisArg, argArray) {
              const query = Reflect.apply(target, thisArg, argArray);
              const first = Array.isArray(argArray[0]) ? String(argArray[0][0] ?? "") : "";
              if (pauseAfterMeta && first.includes("sync_log_meta")) {
                pauseAfterMeta = false;
                return Effect.tap(query, () =>
                  Deferred.succeed(metaRead, undefined).pipe(
                    Effect.andThen(Deferred.await(writerCommitted)),
                  ),
                );
              }
              return query;
            },
          });

          const log = yield* makeSqliteSyncLog({
            readSql: (use) =>
              Effect.suspend(() => {
                readerCalls += 1;
                return use(pausedReader);
              }),
          }).pipe(Effect.provideService(SqlClient.SqlClient, writer));

          const append = (nums: ReadonlyArray<number>) =>
            log.append(
              nums.map((n) => ({
                entity: "thread",
                id: `t-${n}`,
                scope: ZERNO,
                op: "upsert" as const,
                ownerId: null,
                value: { n },
              })),
            );
          yield* append([1, 2]);
          pauseAfterMeta = true;
          const readFiber = yield* log.readSince(syncSeqZero).pipe(Effect.forkChild);
          yield* Deferred.await(metaRead);
          yield* append([3]);
          yield* Deferred.succeed(writerCommitted, undefined);

          const snapshotRead = yield* Fiber.join(readFiber);
          const afterRead = yield* log.readSince(SyncSeq.make(2));
          return { readerCalls, snapshotRead, afterRead };
        }).pipe(Effect.provide(Reactivity.layer)),
      ),
    );

    expect(result.readerCalls).toBe(2);
    expect(result.snapshotRead).toMatchObject({ _tag: "Rows", lastSeq: SyncSeq.make(2) });
    if (result.snapshotRead._tag === "Rows") {
      expect(result.snapshotRead.rows.map((row) => row.id)).toEqual(["t-1", "t-2"]);
    }
    expect(result.afterRead).toMatchObject({ _tag: "Rows", lastSeq: SyncSeq.make(3) });
    if (result.afterRead._tag === "Rows") {
      expect(result.afterRead.rows.map((row) => row.id)).toEqual(["t-3"]);
    }
  });
});
