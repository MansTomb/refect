import { describe, expect, test } from "bun:test";
import { Option, Schema } from "effect";
import {
  defaultDesktopAssetBudget,
  defaultWebAssetBudget,
  effectiveBudgetBytes,
  estimateUtf8Bytes,
  fitsSingleItemLimit,
  selectLruEvictions,
} from "../src/budget";
import {
  MutationId,
  ScopeId,
  ScopePrefetchResult,
  SyncPacket,
  SyncSeq,
  scopeId,
} from "../src/protocol";

describe("sync protocol", () => {
  test("validates product-agnostic ScopeIds and prefixed scopeId helper", () => {
    for (const [kind, id] of [
      ["project", "p-1"],
      ["repo", "r-1"],
      ["vault", "v-1"],
      ["taskspace", "ts-1"],
      ["channel", "ch-1"],
      ["custom", "c-1"],
    ] as const) {
      const encoded = scopeId(kind, id);
      expect(String(encoded)).toBe(`${kind}:${id}`);
      expect(Schema.is(ScopeId)(encoded)).toBe(true);
    }

    expect(Schema.decodeUnknownOption(ScopeId)("zerno")).toEqual(
      Option.some(ScopeId.make("zerno")),
    );
    for (const bad of ["", "x".repeat(129)]) {
      expect(Schema.decodeUnknownOption(ScopeId)(bad)).toEqual(Option.none());
    }
    expect(() => scopeId("", "id")).toThrow();
    expect(() => scopeId("repo", "")).toThrow();
    expect(() => scopeId("a:b", "id")).toThrow();
  });

  test("round-trips SyncPacket variants including ScopeDeltas and ScopePrefetchResult through JSON codec", () => {
    const codec = Schema.encodeUnknownSync(Schema.fromJsonString(SyncPacket));
    const decode = Schema.decodeUnknownSync(Schema.fromJsonString(SyncPacket));
    const scope = scopeId("repo", "zerno");

    const deltaBatch: SyncPacket = {
      _tag: "DeltaBatch",
      syncSeq: SyncSeq.make(42),
      deltas: [
        {
          seq: SyncSeq.make(42),
          entity: "thread",
          id: "t-1",
          scope,
          op: "upsert",
          value: { title: "Fix contrast" },
          ackMutationId: MutationId.make("mut-1"),
          at: 1_700_000_000_000,
        },
      ],
    };
    expect(decode(codec(deltaBatch))).toEqual(deltaBatch);

    const scopeDeltas: SyncPacket = {
      _tag: "ScopeDeltas",
      scope,
      syncSeq: SyncSeq.make(45),
      deltas: deltaBatch.deltas,
    };
    expect(decode(codec(scopeDeltas))).toEqual(scopeDeltas);

    const prefetchCodec = Schema.encodeUnknownSync(Schema.fromJsonString(ScopePrefetchResult));
    const prefetchDecode = Schema.decodeUnknownSync(Schema.fromJsonString(ScopePrefetchResult));
    const emptyDeltas: ScopePrefetchResult = {
      _tag: "ScopeDeltas",
      scope,
      deltas: [],
      syncSeq: SyncSeq.make(45),
    };
    expect(prefetchDecode(prefetchCodec(emptyDeltas))).toEqual(emptyDeltas);
  });
});

describe("disk budgets and LRU eviction", () => {
  test("caps web asset budget to 5% of browser quota when smaller than 150 MB", () => {
    expect(effectiveBudgetBytes(defaultWebAssetBudget, 1_000_000_000)).toBe(50_000_000);
    expect(effectiveBudgetBytes(defaultWebAssetBudget, 10_000_000_000)).toBe(
      defaultWebAssetBudget.maxBytes,
    );
    expect(effectiveBudgetBytes(defaultWebAssetBudget, undefined)).toBe(
      defaultWebAssetBudget.maxBytes,
    );
    expect(effectiveBudgetBytes(defaultDesktopAssetBudget, 500_000_000)).toBe(
      defaultDesktopAssetBudget.maxBytes,
    );
  });

  test("rejects single items above the 8 MB threshold", () => {
    expect(fitsSingleItemLimit(defaultWebAssetBudget, 8 * 1024 * 1024)).toBe(true);
    expect(fitsSingleItemLimit(defaultWebAssetBudget, 8 * 1024 * 1024 + 1)).toBe(false);
  });

  test("evicts oldest unpinned entries first until incoming write fits", () => {
    const evict = selectLruEvictions(
      [
        { key: "pinned-oldest", bytes: 40, lastUsedAt: 1, pinned: true },
        { key: "old-a", bytes: 40, lastUsedAt: 2 },
        { key: "old-b", bytes: 40, lastUsedAt: 3 },
        { key: "fresh", bytes: 20, lastUsedAt: 10 },
      ],
      30,
      100,
    );
    expect(evict).toEqual(["old-a", "old-b"]);
  });

  test("estimates UTF-8 byte lengths accurately for Cyrillic payloads", () => {
    expect(estimateUtf8Bytes("abc")).toBe(3);
    expect(estimateUtf8Bytes("Привіт")).toBe(12);
  });
});
