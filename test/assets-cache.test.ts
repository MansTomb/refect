import { describe, expect, test } from "bun:test";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect } from "effect";
import { makeBoundedAssetCache, memoryAssetBackend, type AssetCacheBudget } from "../src/assets";
import { fsCasAssetBackend } from "../src/assets/fs-cas";

const smallBudget: AssetCacheBudget = {
  maxBytes: 1000,
  maxQuotaFraction: 1,
  maxSingleItemBytes: 400,
};

const dirBytes = (dir: string): number => {
  const blobs = join(dir, "blobs");
  if (!existsSync(blobs)) return 0;
  let total = 0;
  for (const name of readdirSync(blobs)) {
    total += statSync(join(blobs, name)).size;
  }
  return total;
};

describe("BoundedAssetCache", () => {
  test("never exceeds maxBytes under burst writes and rejects oversized items", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const cache = yield* makeBoundedAssetCache(memoryAssetBackend(), smallBudget);

        const oversized = yield* cache.put("huge", new Uint8Array(401), "video/mp4");
        expect(oversized.stored).toBe(false);

        for (let i = 0; i < 20; i++) {
          const put = yield* cache.put(`img-${i}`, new Uint8Array(250), "image/webp");
          expect(put.stored).toBe(true);
          expect(put.totalBytes).toBeLessThanOrEqual(smallBudget.maxBytes);
        }

        const stats = yield* cache.stats;
        const oldest = yield* cache.get("img-0");
        const newest = yield* cache.get("img-19");
        return { stats, oldest, newest };
      }),
    );

    expect(result.stats.totalBytes).toBeLessThanOrEqual(1000);
    expect(result.stats.count).toBe(4);
    expect(result.oldest).toBeUndefined();
    expect(result.newest?.bytes.byteLength).toBe(250);
  });

  test("enforces disk cap on fsCasAssetBackend, sweeps orphans on boot, and wipes cleanly", async () => {
    const dir = mkdtempSync(join(tmpdir(), "sync-cas-test-"));
    try {
      await Effect.runPromise(
        Effect.gen(function* () {
          const cache = yield* makeBoundedAssetCache(fsCasAssetBackend(dir), smallBudget);
          for (let i = 0; i < 10; i++) {
            yield* cache.put(`k-${i}`, new Uint8Array(300), "image/png");
          }
          expect(dirBytes(dir)).toBeLessThanOrEqual(smallBudget.maxBytes);
        }),
      );

      writeFileSync(join(dir, "blobs", "orphan-blob"), new Uint8Array(500));

      const afterReboot = await Effect.runPromise(
        Effect.gen(function* () {
          const cache = yield* makeBoundedAssetCache(fsCasAssetBackend(dir), smallBudget);
          const stats = yield* cache.stats;
          const bytesBeforeWipe = dirBytes(dir);
          yield* cache.wipe;
          return { stats, bytesBeforeWipe };
        }),
      );

      expect(afterReboot.stats.totalBytes).toBeLessThanOrEqual(smallBudget.maxBytes);
      expect(afterReboot.bytesBeforeWipe).toBeLessThanOrEqual(smallBudget.maxBytes);
      expect(existsSync(join(dir, "blobs", "orphan-blob"))).toBe(false);
      expect(existsSync(dir)).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("respects 5% browser quota fraction when quota is smaller than maxBytes", async () => {
    const webBudget: AssetCacheBudget = {
      maxBytes: 150 * 1024 * 1024,
      maxQuotaFraction: 0.05,
      maxSingleItemBytes: 8 * 1024 * 1024,
    };

    const stats = await Effect.runPromise(
      Effect.gen(function* () {
        const cache = yield* makeBoundedAssetCache(memoryAssetBackend(10_000), webBudget);
        yield* cache.put("a", new Uint8Array(400), "image/webp");
        yield* cache.put("b", new Uint8Array(400), "image/webp");
        return yield* cache.stats;
      }),
    );

    expect(stats.maxBytes).toBe(500);
    expect(stats.totalBytes).toBe(400);
    expect(stats.count).toBe(1);
  });

  test("fsCasAssetBackend removes crash-leftover temp blobs on boot and counts undeletable blobs", async () => {
    const dir = mkdtempSync(join(tmpdir(), "sync-cas-test-"));
    const blobs = join(dir, "blobs");
    try {
      mkdirSync(blobs, { recursive: true });
      writeFileSync(join(blobs, "abc.123.456.tmp"), new Uint8Array(300));
      writeFileSync(join(dir, "index.json.123.456.tmp"), new Uint8Array(300));
      writeFileSync(join(blobs, "stuck-orphan"), new Uint8Array(500));
      chmodSync(blobs, 0o555);

      const blocked = await Effect.runPromise(
        Effect.gen(function* () {
          const cache = yield* makeBoundedAssetCache(fsCasAssetBackend(dir), smallBudget);
          const stats = yield* cache.stats;
          const put = yield* cache.put("big", new Uint8Array(400), "image/png");
          return { stats, put };
        }),
      );
      expect(blocked.stats.totalBytes).toBe(800);
      expect(blocked.put.stored).toBe(false);
      expect(readdirSync(dir).filter((name) => name.endsWith(".tmp"))).toEqual([]);

      chmodSync(blobs, 0o755);
      writeFileSync(join(blobs, "abc.123.456.tmp"), new Uint8Array(300));
      const recovered = await Effect.runPromise(
        Effect.gen(function* () {
          const cache = yield* makeBoundedAssetCache(fsCasAssetBackend(dir), smallBudget);
          const put = yield* cache.put("big", new Uint8Array(400), "image/png");
          return { put, stats: yield* cache.stats };
        }),
      );
      expect(recovered.put.stored).toBe(true);
      expect(recovered.stats.totalBytes).toBe(400);
      expect(readdirSync(blobs).filter((name) => name.endsWith(".tmp"))).toEqual([]);
      expect(readdirSync(dir).filter((name) => name.endsWith(".tmp"))).toEqual([]);
      expect(dirBytes(dir)).toBe(400);
    } finally {
      chmodSync(blobs, 0o755);
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("fsCasAssetBackend removes the index temp file when the index rename fails", async () => {
    const dir = mkdtempSync(join(tmpdir(), "sync-cas-test-"));
    try {
      mkdirSync(join(dir, "index.json", "occupied"), { recursive: true });
      const backend = fsCasAssetBackend(dir);
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const saved = yield* Effect.exit(
            backend.saveIndex([{ key: "a", bytes: 1, lastUsedAt: 1, contentType: "image/png" }]),
          );
          const untracked = backend.untrackedBytes ?? Effect.succeed(0);
          return { saved, untracked: yield* untracked };
        }),
      );
      expect(result.saved._tag).toBe("Failure");
      expect(result.untracked).toBe(0);
      expect(readdirSync(dir).filter((name) => name.endsWith(".tmp"))).toEqual([]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
