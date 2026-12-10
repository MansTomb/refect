import { afterEach, describe, expect, test } from "bun:test";
import { Effect, Exit, Layer } from "effect";
import { indexedDbStorage, isIndexedDbAvailable } from "../src/client/storage-indexeddb";
import { namespaceName } from "../src/client/storage";
import type { StorageNamespace } from "../src/client/model";

const namespace: StorageNamespace = { appNamespace: "app", userId: "u-1", schemaVersion: 1 };
const stale = namespaceName({ ...namespace, schemaVersion: 0 });

const blocked = () => {
  throw new DOMException("The operation is insecure.", "SecurityError");
};

const install = (factory: Partial<IDBFactory>) =>
  Object.defineProperty(globalThis, "indexedDB", { value: factory, configurable: true });

afterEach(() => {
  Reflect.deleteProperty(globalThis, "indexedDB");
});

const openFailure = () =>
  Effect.runPromise(
    Effect.suspend(() => Layer.build(indexedDbStorage({ namespace }))).pipe(
      Effect.scoped,
      Effect.exit,
    ),
  );

describe("IndexedDB storage in a browser that blocks storage", () => {
  test.each([
    {
      name: "the sync database open throws",
      operation: "open",
      factory: { databases: async () => [], open: blocked },
    },
    {
      name: "removing an older database throws",
      operation: "deleteDatabase",
      factory: { databases: async () => [{ name: stale, version: 2 }], deleteDatabase: blocked },
    },
    {
      name: "listing databases throws",
      operation: "databases",
      factory: { databases: blocked },
    },
  ])("fails with a storage error when $name synchronously", async ({ operation, factory }) => {
    install(factory);
    const exit = await openFailure();
    expect(Exit.isFailure(exit) && Exit.findErrorOption(exit)).toMatchObject({
      value: { _tag: "SyncStorageError", operation },
    });
  });

  test("reports IndexedDB as unavailable when reading it throws", () => {
    Object.defineProperty(globalThis, "indexedDB", { get: blocked, configurable: true });
    expect(isIndexedDbAvailable()).toBe(false);
  });
});
