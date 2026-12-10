import { join } from "node:path";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import { Clock, Effect, FileSystem, Layer, Schema } from "effect";
import { Digest } from "effect/crypto";
import {
  toAssetCacheError,
  type AssetBackend,
  type AssetCacheError,
  type AssetIndexEntry,
} from "./cache";

const INDEX_FILE = "index.json";
const BLOBS_DIR = "blobs";

const DiskIndexEntry = Schema.Struct({
  key: Schema.String,
  bytes: Schema.Number,
  lastUsedAt: Schema.Number,
  contentType: Schema.String,
});

const decodeDiskIndex = Schema.decodeEffect(Schema.fromJsonString(Schema.Array(DiskIndexEntry)));
const encodeDiskIndex = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));

const utf8 = new TextEncoder();

const nodeServices = Layer.merge(NodeFileSystem.layer, NodeCrypto.layerDigest);

type CasServices = FileSystem.FileSystem | Digest.Digest;

const blobFileName = (key: string) =>
  Effect.flatMap(Digest.Digest, (digest) => digest.digestHex(Digest.sha256, utf8.encode(key)));

const tempPathFor = (target: string) =>
  Effect.map(Clock.currentTimeMillis, (now) => `${target}.${process.pid}.${now}.tmp`);

const onDisk = <A, E>(
  operation: string,
  effect: Effect.Effect<A, E, CasServices>,
): Effect.Effect<A, AssetCacheError> =>
  effect.pipe(
    Effect.mapError((cause) => toAssetCacheError(operation, cause)),
    Effect.provide(nodeServices),
  );

export const fsCasAssetBackend = (rootDir: string): AssetBackend => {
  const blobsDir = join(rootDir, BLOBS_DIR);
  const indexPath = join(rootDir, INDEX_FILE);
  let reconciled = false;
  const stranded = new Map<string, number>();

  const ensureDirs = Effect.flatMap(FileSystem.FileSystem, (fs) =>
    fs.makeDirectory(blobsDir, { recursive: true }),
  );

  const removeFile = (path: string) =>
    Effect.flatMap(FileSystem.FileSystem, (fs) =>
      fs.remove(path).pipe(
        Effect.andThen(
          Effect.sync(() => {
            stranded.delete(path);
          }),
        ),
        Effect.catch(() =>
          fs.stat(path).pipe(
            Effect.map((info) => {
              stranded.set(path, Number(info.size));
            }),
            Effect.catch(() =>
              Effect.sync(() => {
                stranded.delete(path);
              }),
            ),
          ),
        ),
      ),
    );

  const removeTempFiles = (dir: string) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      for (const fileName of yield* fs.readDirectory(dir)) {
        if (fileName.endsWith(".tmp")) yield* removeFile(join(dir, fileName));
      }
    });

  const blobPath = (key: string) =>
    Effect.map(blobFileName(key), (fileName) => join(blobsDir, fileName));

  const replaceFile = <E>(
    target: string,
    write: (tmp: string) => Effect.Effect<void, E, FileSystem.FileSystem>,
  ) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tmp = yield* tempPathFor(target);
      yield* write(tmp).pipe(
        Effect.andThen(fs.rename(tmp, target)),
        Effect.tapError(() => removeFile(tmp)),
      );
    });

  const readIndex = Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    if (!(yield* fs.exists(indexPath))) return [];
    return yield* fs.readFileString(indexPath, "utf8").pipe(
      Effect.flatMap(decodeDiskIndex),
      Effect.orElseSucceed((): ReadonlyArray<AssetIndexEntry> => []),
    );
  });

  return {
    loadIndex: onDisk(
      "loadIndex",
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        yield* ensureDirs;
        const entries: ReadonlyArray<AssetIndexEntry> = yield* readIndex;
        const validFiles = new Set<string>();
        const verified: Array<AssetIndexEntry> = [];
        for (const entry of entries) {
          const fileName = yield* blobFileName(entry.key);
          const fullPath = join(blobsDir, fileName);
          if (!(yield* fs.exists(fullPath))) continue;
          const info = yield* fs.stat(fullPath);
          validFiles.add(fileName);
          verified.push({ ...entry, bytes: Number(info.size) });
        }
        if (!reconciled) {
          reconciled = true;
          yield* removeTempFiles(rootDir);
          for (const fileName of yield* fs.readDirectory(blobsDir)) {
            if (!validFiles.has(fileName)) yield* removeFile(join(blobsDir, fileName));
          }
        }
        return verified;
      }),
    ),
    saveIndex: (entries) =>
      onDisk(
        "saveIndex",
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          yield* ensureDirs;
          const json = yield* encodeDiskIndex(entries);
          yield* replaceFile(indexPath, (tmp) => fs.writeFileString(tmp, json));
        }),
      ),
    readBlob: (key) =>
      onDisk(
        "readBlob",
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* blobPath(key);
          if (!(yield* fs.exists(path))) return undefined;
          const bytes = new Uint8Array(yield* fs.readFile(path));
          return { bytes, contentType: "application/octet-stream" };
        }),
      ),
    writeBlob: (key, bytes) =>
      onDisk(
        "writeBlob",
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          yield* ensureDirs;
          const target = yield* blobPath(key);
          yield* replaceFile(target, (tmp) => fs.writeFile(tmp, bytes));
          stranded.delete(target);
        }),
      ),
    deleteBlobs: (keys) =>
      onDisk(
        "deleteBlobs",
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          for (const key of keys) {
            const target = yield* blobPath(key);
            if (yield* fs.exists(target)) yield* removeFile(target);
          }
        }),
      ),
    untrackedBytes: onDisk(
      "untrackedBytes",
      Effect.gen(function* () {
        for (const path of Array.from(stranded.keys())) yield* removeFile(path);
        let sum = 0;
        for (const bytes of stranded.values()) sum += bytes;
        return sum;
      }),
    ),
    wipeAll: onDisk(
      "wipeAll",
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        reconciled = false;
        stranded.clear();
        if (yield* fs.exists(rootDir)) {
          yield* fs.remove(rootDir, { recursive: true, force: true });
        }
      }),
    ),
  };
};
