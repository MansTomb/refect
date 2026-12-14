import { describe, expect, test } from "bun:test";
import { Context, Effect, Layer, Option } from "effect";
import { TestClock } from "effect/testing";
import type { ClientMetadataBudget } from "../src/budget";
import {
  SyncStorage,
  makeMemoryDisk,
  memoryStorage,
  type MemoryDisk,
  planCommit,
  type RecordWrite,
} from "../src/client/storage";
import type { StorageNamespace } from "../src/client/model";
import { ClientId, MutationId, SyncSeq, scopeId, type SyncScope } from "../src/protocol";
import { record, runTest } from "./client-harness";

const megabyte = 1024 * 1024;
const oneMegabyte: ClientMetadataBudget = {
  maxBytes: megabyte,
  maxTier1Groups: 200,
  maxTier1ItemsPerGroup: 50,
};

const namespace = (userId = "u-1", schemaVersion = 1): StorageNamespace => ({
  appNamespace: "app",
  userId,
  schemaVersion,
});

const open = (disk: MemoryDisk, budget: ClientMetadataBudget, ns = namespace()) =>
  Layer.build(memoryStorage({ disk, namespace: ns, budget })).pipe(
    Effect.map((context) => Context.get(context, SyncStorage)),
  );

const blob = (bytes: number) => "x".repeat(bytes);

const repoScope = (id: string) => scopeId("repo", id);

const write = (
  entity: string,
  id: string,
  scope: SyncScope,
  tier: 0 | 1,
  bytes: number,
): RecordWrite => ({ record: record(entity, id, scope, blob(bytes)), tier });

const rowBytes = (row: unknown) => new TextEncoder().encode(JSON.stringify(row)).byteLength;

const keysOf = (storage: SyncStorage["Service"]) =>
  Effect.map(storage.loadSnapshot, ({ records }) => new Set(records.map((stored) => stored.key)));

describe("bounded sync storage", () => {
  test("writing 5 MB into a 1 MB cap never exceeds the cap and keeps the newest records", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const storage = yield* open(disk, oneMegabyte);
        for (let batch = 0; batch < 10; batch += 1) {
          yield* TestClock.adjust("1 second");
          const writes = Array.from({ length: 10 }, (_, index) =>
            write("frame", `f-${batch}-${index}`, repoScope(`scope-${index}`), 1, 50 * 1024),
          );
          const result = yield* storage.commit({ puts: writes });
          expect(result.usedBytes).toBeLessThanOrEqual(megabyte);
          expect(disk.totalBytes()).toBeLessThanOrEqual(megabyte);
        }
        const usage = yield* storage.stats;
        expect(usage.bytes).toBeLessThanOrEqual(megabyte);
        expect(usage.bytes).toBeGreaterThan(megabyte * 0.8);
        const keys = yield* keysOf(storage);
        expect(keys.has("frame\u0000f-9-9")).toBe(true);
        expect(keys.has("frame\u0000f-0-0")).toBe(false);
      }),
    ));

  test("evicts Tier-1 records before pinned Tier-0 records", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const storage = yield* open(disk, oneMegabyte);
        const pinned = Array.from({ length: 10 }, (_, index) =>
          write("project", `p-${index}`, null, 0, 50 * 1024),
        );
        yield* storage.commit({ puts: pinned });
        yield* TestClock.adjust("1 second");
        const result = yield* storage.commit({
          puts: Array.from({ length: 20 }, (_, index) =>
            write("frame", `f-${index}`, repoScope("zerno"), 1, 50 * 1024),
          ),
        });
        expect(result.incomplete).toBe(false);
        expect(result.usedBytes).toBeLessThanOrEqual(megabyte);
        const records = (yield* storage.loadSnapshot).records;
        expect(records.filter((stored) => stored.tier === 0)).toHaveLength(10);
        expect(records.filter((stored) => stored.tier === 1).length).toBeLessThan(20);
        expect(disk.totalBytes()).toBeLessThanOrEqual(megabyte);
      }),
    ));

  test("caps Tier-0 records too and marks the cache cold so the next boot bootstraps", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const storage = yield* open(disk, oneMegabyte);
        yield* storage.commit({ meta: { syncSeq: SyncSeq.make(42), schemaVersion: 1 } });
        const result = yield* storage.commit({
          puts: Array.from({ length: 30 }, (_, index) =>
            write("project", `p-${index}`, null, 0, 50 * 1024),
          ),
        });
        expect(result.incomplete).toBe(true);
        expect(result.usedBytes).toBeLessThanOrEqual(megabyte);
        expect(disk.totalBytes()).toBeLessThanOrEqual(megabyte);
        const meta = (yield* storage.loadSnapshot).meta;
        expect(Option.map(meta, (value) => value.syncSeq)).toEqual(Option.some(SyncSeq.make(0)));
      }),
    ));

  test("rejects a single record larger than the whole budget", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const storage = yield* open(disk, oneMegabyte);
        yield* storage.commit({ puts: [write("frame", "small", repoScope("zerno"), 1, 1024)] });
        const result = yield* storage.commit({
          puts: [write("frame", "huge", repoScope("zerno"), 1, 2 * megabyte)],
        });
        expect(result.rejected).toEqual(["frame\u0000huge"]);
        expect(yield* keysOf(storage)).toEqual(new Set(["frame\u0000small"]));
      }),
    ));

  test("limits Tier-1 groups by recency without partial scope eviction", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const storage = yield* open(disk, {
          maxBytes: megabyte,
          maxTier1Groups: 3,
          maxTier1ItemsPerGroup: 10,
        });
        for (const scope of ["a", "b", "c", "d"]) {
          yield* TestClock.adjust("1 second");
          yield* storage.commit({
            puts: ["1", "2", "3"].map((id) =>
              write("frame", `${scope}-${id}`, repoScope(scope), 1, 10),
            ),
          });
        }
        const usage = yield* storage.stats;
        expect(usage.tier1Groups).toBe(3);
        expect(usage.records).toBe(9);
        const keys = yield* keysOf(storage);
        expect([...keys].some((key) => key.includes("a-"))).toBe(false);
        expect([...keys].filter((key) => key.includes("b-"))).toHaveLength(3);
      }),
    ));

  test("enforces a smaller budget on boot", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const generous = yield* open(disk, { ...oneMegabyte, maxBytes: 2 * megabyte });
        yield* generous.commit({
          puts: Array.from({ length: 30 }, (_, index) =>
            write("frame", `f-${index}`, repoScope("s"), 1, 40 * 1024),
          ),
        });
        expect(disk.totalBytes()).toBeGreaterThan(megabyte);
        const strict = yield* open(disk, oneMegabyte);
        expect((yield* strict.stats).bytes).toBeLessThanOrEqual(megabyte);
        expect(disk.totalBytes()).toBeLessThanOrEqual(megabyte);
      }),
    ));

  test("counts the outbox toward the budget and evicts records to keep it", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const storage = yield* open(disk, oneMegabyte);
        yield* storage.commit({
          puts: Array.from({ length: 19 }, (_, index) =>
            write("frame", `f-${index}`, repoScope("s"), 1, 50 * 1024),
          ),
        });
        const outbox = [
          {
            envelope: {
              mutationId: MutationId.make("m-1"),
              clientId: ClientId.make("c-1"),
              kind: "frame.rename",
              payload: blob(200 * 1024),
              createdAt: 0,
            },
            patches: [],
          },
        ];
        const result = yield* storage.commit({
          outbox: { ops: outbox.map((mutation) => ({ _tag: "Put" as const, mutation })) },
        });
        expect(result.evicted.length).toBeGreaterThan(0);
        expect(disk.totalBytes()).toBeLessThanOrEqual(megabyte);
        expect((yield* storage.loadSnapshot).outbox.map((row) => row.mutation)).toEqual(outbox);
      }),
    ));

  test("a schema version bump and wipeUser leave zero bytes behind", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const v1 = yield* open(disk, oneMegabyte, namespace("u-1", 1));
        yield* v1.commit({ puts: [write("frame", "f-1", repoScope("s"), 1, 10 * 1024)] });
        yield* v1.commit({ meta: { syncSeq: SyncSeq.make(9), schemaVersion: 1 } });
        expect(disk.totalBytes()).toBeGreaterThan(10 * 1024);

        const v2 = yield* open(disk, oneMegabyte, namespace("u-1", 2));
        expect(disk.totalBytes()).toBe(0);
        expect((yield* v2.loadSnapshot).records).toEqual([]);
        expect((yield* v2.loadSnapshot).meta).toEqual(Option.none());

        yield* v2.commit({ puts: [write("frame", "f-2", repoScope("s"), 1, 1024)] });
        const other = yield* open(disk, oneMegabyte, namespace("u-2", 2));
        yield* other.commit({ puts: [write("frame", "f-3", repoScope("s"), 1, 1024)] });
        const otherBytes = (yield* other.stats).bytes;

        yield* v2.wipeUser;
        expect(disk.totalBytes()).toBe(otherBytes);
        yield* other.wipeUser;
        expect(disk.totalBytes()).toBe(0);
      }),
    ));

  test("record byte accounting covers both the record row and its IndexedDB index row", () =>
    runTest(
      Effect.gen(function* () {
        const storage = yield* open(makeMemoryDisk(), oneMegabyte);
        yield* storage.commit({
          puts: [{ ...write("thread", "t-1", repoScope("zerno"), 1, 16), seq: SyncSeq.make(3) }],
          meta: { syncSeq: SyncSeq.make(3), schemaVersion: 1 },
        });
        const [stored] = (yield* storage.loadSnapshot).records;
        if (stored === undefined) return yield* Effect.die("record was not stored");
        expect(stored.bytes).toBeGreaterThanOrEqual(
          rowBytes({ ...stored, lastUsedAt: Date.now() }) +
            rowBytes({ ...stored, lastUsedAt: Date.now(), value: null }),
        );
      }),
    ));

  test("evicting a cold scope from the LRU leaves the other scopes hydrated, with no global incomplete", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const storage = yield* open(disk, {
          maxBytes: megabyte,
          maxTier1Groups: 2,
          maxTier1ItemsPerGroup: 10,
        });
        const cold = repoScope("cold");
        const warmA = repoScope("warm-a");
        const warmB = repoScope("warm-b");

        yield* TestClock.adjust("1 second");
        yield* storage.commit({
          puts: [
            write("account", "self", null, 0, 128),
            write("thread", "cold-1", cold, 1, 256),
            write("thread", "cold-2", cold, 1, 256),
          ],
          meta: {
            syncSeq: SyncSeq.make(10),
            schemaVersion: 1,
            hydratedScopes: {
              [cold]: { seq: SyncSeq.make(10), lastUsedAt: 1_000 },
            },
          },
        });

        yield* TestClock.adjust("1 second");
        yield* storage.commit({
          puts: [write("thread", "a-1", warmA, 1, 256)],
          meta: {
            syncSeq: SyncSeq.make(11),
            schemaVersion: 1,
            hydratedScopes: {
              [cold]: { seq: SyncSeq.make(10), lastUsedAt: 1_000 },
              [warmA]: { seq: SyncSeq.make(11), lastUsedAt: 2_000 },
            },
          },
        });

        yield* TestClock.adjust("1 second");
        const result = yield* storage.commit({
          puts: [write("thread", "b-1", warmB, 1, 256)],
          meta: {
            syncSeq: SyncSeq.make(12),
            schemaVersion: 1,
            hydratedScopes: {
              [cold]: { seq: SyncSeq.make(10), lastUsedAt: 1_000 },
              [warmA]: { seq: SyncSeq.make(11), lastUsedAt: 2_000 },
              [warmB]: { seq: SyncSeq.make(12), lastUsedAt: 3_000 },
            },
          },
        });

        expect(result.incomplete).toBe(false);
        expect(result.evictedScopes).toEqual([cold]);
        const snapshot = yield* storage.loadSnapshot;
        expect(snapshot.records.map((r) => r.id).toSorted()).toEqual(["a-1", "b-1", "self"]);
        expect(Option.map(snapshot.meta, (meta) => meta.incomplete)).toEqual(Option.some(false));
        expect(Option.map(snapshot.meta, (meta) => meta.syncSeq)).toEqual(
          Option.some(SyncSeq.make(12)),
        );
        expect(Option.map(snapshot.meta, (meta) => meta.hydratedScopes)).toEqual(
          Option.some({
            [warmA]: { seq: SyncSeq.make(11), lastUsedAt: 2_000 },
            [warmB]: { seq: SyncSeq.make(12), lastUsedAt: 3_000 },
          }),
        );
      }),
    ));

  test("enforces per-group Tier-1 item limits when maxTier1ItemsPerGroup is a function", () =>
    runTest(
      Effect.gen(function* () {
        const disk = makeMemoryDisk();
        const storage = yield* open(disk, {
          maxBytes: megabyte,
          maxTier1Groups: 10,
          maxTier1ItemsPerGroup: (group) => {
            if (group.startsWith("channel:")) return 2;
            if (group.startsWith("taskspace:")) return 5;
            return 1;
          },
        });
        const channel = scopeId("channel", "general");
        const taskspace = scopeId("taskspace", "core");
        const fallback = scopeId("other", "misc");
        for (let i = 1; i <= 5; i += 1) {
          yield* TestClock.adjust("1 second");
          yield* storage.commit({
            puts: [
              write("msg", `m-${i}`, channel, 1, 32),
              write("task", `t-${i}`, taskspace, 1, 32),
              write("item", `o-${i}`, fallback, 1, 32),
            ],
            meta: {
              syncSeq: SyncSeq.make(i),
              schemaVersion: 1,
              hydratedScopes: {
                [channel]: { seq: SyncSeq.make(i), lastUsedAt: i * 1_000 },
                [taskspace]: { seq: SyncSeq.make(i), lastUsedAt: i * 1_000 },
                [fallback]: { seq: SyncSeq.make(i), lastUsedAt: i * 1_000 },
              },
            },
          });
        }
        const snapshot = yield* storage.loadSnapshot;
        const byScope = (target: string) =>
          snapshot.records.filter((r) => r.scope === target).map((r) => r.id);
        expect(byScope(channel).toSorted()).toEqual(["m-4", "m-5"]);
        expect(byScope(taskspace).toSorted()).toEqual(["t-1", "t-2", "t-3", "t-4", "t-5"]);
        expect(byScope(fallback)).toEqual(["o-5"]);
        expect(Option.getOrThrow(snapshot.meta).hydratedScopes).toEqual({
          [taskspace]: { seq: SyncSeq.make(5), lastUsedAt: 5_000 },
        });
        expect(Option.map(snapshot.meta, (meta) => meta.incomplete)).toEqual(Option.some(false));
      }),
    ));

  test("a regressive snapshot commit still stores the outcomes it carries", () => {
    const mutationId = MutationId.make("m-applied");
    const sent = {
      mutationId,
      order: 0,
      bytes: 10,
      mutation: {
        envelope: {
          mutationId,
          clientId: ClientId.make("c-1"),
          kind: "thread.rename",
          payload: {},
          createdAt: 1,
        },
        patches: [],
      },
      state: { _tag: "Sent" as const },
    };
    const plan = planCommit(
      {
        index: [],
        meta: { syncSeq: SyncSeq.make(10), schemaVersion: 1, incomplete: false },
        outbox: [sent],
      },
      {
        replaceAll: true,
        meta: { syncSeq: SyncSeq.make(5), schemaVersion: 1 },
        outbox: {
          ops: [
            {
              _tag: "Settle",
              mutationId,
              settlement: { _tag: "Applied", syncSeq: SyncSeq.make(9) },
            },
          ],
        },
      },
      oneMegabyte,
      100,
    );
    if (plan._tag !== "Planned") throw new Error("The commit exceeded the budget");
    expect(plan.write.clearRecords).toBe(false);
    expect(plan.write.outboxPuts.map((row) => [row.mutationId, row.state])).toEqual([
      [
        mutationId,
        { _tag: "Settled", settlement: { _tag: "Applied", syncSeq: SyncSeq.make(9) }, at: 100 },
      ],
    ]);
  });
});
