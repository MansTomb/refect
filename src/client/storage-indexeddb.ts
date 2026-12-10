import { Effect, Layer, Option, Result, Schema } from "effect";
import type { ClientMetadataBudget } from "../budget";
import {
  StoredOutboxEntry,
  StoredRecord,
  SyncMeta,
  SyncStorageError,
  type StorageNamespace,
} from "./model";
import {
  SyncStorage,
  makeSyncStorage,
  namespaceName,
  namespaceUserPrefix,
  normalizeLegacyOutboxEntry,
  type DriverSnapshot,
  type DriverState,
  type IndexEntry,
  type StorageDriver,
} from "./storage";

const databaseVersion = 2;
const recordsStore = "records";
const indexStore = "index";
const kvStore = "kv";
const outboxStore = "outbox";
const metaKey = "meta";
const allStores = [recordsStore, indexStore, kvStore, outboxStore];

const decodeRecord = Schema.decodeUnknownOption(StoredRecord);
const decodeMeta = Schema.decodeUnknownOption(SyncMeta);
const decodeOutboxEntry = Schema.decodeUnknownOption(StoredOutboxEntry);

const SignOutSignal = Schema.TaggedStruct("SignOut", { databasePrefix: Schema.String });
const decodeSignOut = Schema.decodeUnknownOption(SignOutSignal);

const storageError = (operation: string, cause: unknown) =>
  new SyncStorageError({
    operation,
    message: cause instanceof Error ? cause.message : String(cause ?? "IndexedDB request failed"),
  });

export const isIndexedDbAvailable = (): boolean =>
  Result.getOrElse(
    Result.try(() => typeof globalThis.indexedDB === "object" && globalThis.indexedDB !== null),
    () => false,
  );

const begin = <R>(
  operation: string,
  start: () => R,
  resume: (effect: Effect.Effect<never, SyncStorageError>) => void,
): R | undefined =>
  Result.match(Result.try({ try: start, catch: (cause) => storageError(operation, cause) }), {
    onSuccess: (value): R | undefined => value,
    onFailure: (error) => {
      resume(Effect.fail(error));
      return undefined;
    },
  });

const deleteDatabase = (name: string) =>
  Effect.callback<void, SyncStorageError>((resume) => {
    const request = begin(
      "deleteDatabase",
      () => globalThis.indexedDB.deleteDatabase(name),
      resume,
    );
    if (request === undefined) return;
    request.addEventListener("success", () => resume(Effect.void));
    request.addEventListener("error", () =>
      resume(Effect.fail(storageError("deleteDatabase", request.error))),
    );
  });

const listMatchingDatabases = (match: (name: string) => boolean) =>
  Effect.tryPromise({
    try: () => globalThis.indexedDB.databases(),
    catch: (cause) => storageError("databases", cause),
  }).pipe(
    Effect.map((databases) =>
      databases.flatMap((database) =>
        database.name !== undefined && match(database.name) ? [database.name] : [],
      ),
    ),
  );

const deleteMatching = (remove: (name: string) => boolean) =>
  Effect.gen(function* () {
    const names = yield* listMatchingDatabases(remove);
    for (const name of names) {
      yield* deleteDatabase(name);
    }
  });

const readLegacyOutbox = (name: string) =>
  Effect.callback<ReadonlyArray<StoredOutboxEntry>>((resume) => {
    let settled = false;
    const done = (entries: ReadonlyArray<StoredOutboxEntry>) => {
      if (settled) return;
      settled = true;
      resume(Effect.succeed(entries));
    };
    const opened = Result.try(() => globalThis.indexedDB.open(name));
    if (Result.isFailure(opened)) {
      done([]);
      return;
    }
    const request = opened.success;
    request.addEventListener("error", () => done([]));
    request.addEventListener("blocked", () => done([]));
    request.addEventListener("success", () => {
      const db = request.result;
      if (!db.objectStoreNames.contains(outboxStore)) {
        db.close();
        done([]);
        return;
      }
      const reading = Result.try(() => {
        const tx = db.transaction([outboxStore], "readonly");
        const getAll = tx.objectStore(outboxStore).getAll();
        tx.addEventListener("complete", () => {
          const entries = decodeAll(getAll.result, normalizeLegacyOutboxEntry).toSorted(
            (a, b) => a.order - b.order,
          );
          db.close();
          done(entries);
        });
        tx.addEventListener("error", () => {
          db.close();
          done([]);
        });
        tx.addEventListener("abort", () => {
          db.close();
          done([]);
        });
      });
      if (Result.isFailure(reading)) {
        db.close();
        done([]);
      }
    });
    return Effect.sync(() => {
      settled = true;
    });
  });

const writeMigratedOutbox = (db: IDBDatabase, entries: ReadonlyArray<StoredOutboxEntry>) =>
  entries.length === 0
    ? Effect.void
    : Effect.callback<void, SyncStorageError>((resume) => {
        const tx = begin("migrateOutbox", () => db.transaction([outboxStore], "readwrite"), resume);
        if (tx === undefined) return;
        const store = tx.objectStore(outboxStore);
        const existingRequest = store.getAll();
        existingRequest.addEventListener("success", () => {
          const existing = decodeAll(existingRequest.result, decodeOutboxEntry);
          const knownIds = new Set(existing.map((entry) => entry.mutationId));
          let order = Math.max(-1, ...existing.map((entry) => entry.order));
          for (const entry of entries) {
            if (knownIds.has(entry.mutationId)) continue;
            knownIds.add(entry.mutationId);
            order += 1;
            store.put({ ...entry, order });
          }
        });
        tx.addEventListener("complete", () => resume(Effect.void));
        tx.addEventListener("abort", () =>
          resume(Effect.fail(storageError("migrateOutbox", tx.error))),
        );
        tx.addEventListener("error", () =>
          resume(Effect.fail(storageError("migrateOutbox", tx.error))),
        );
      });

const openDatabase = (name: string) =>
  Effect.callback<IDBDatabase, SyncStorageError>((resume) => {
    let settled = false;
    const settle = (effect: Effect.Effect<IDBDatabase, SyncStorageError>) => {
      if (settled) return;
      settled = true;
      resume(effect);
    };
    const request = begin("open", () => globalThis.indexedDB.open(name, databaseVersion), settle);
    if (request === undefined) return;
    request.addEventListener("upgradeneeded", () => {
      const db = request.result;
      for (const store of Array.from(db.objectStoreNames)) db.deleteObjectStore(store);
      db.createObjectStore(recordsStore, { keyPath: "key" });
      db.createObjectStore(indexStore, { keyPath: "key" });
      db.createObjectStore(kvStore);
      db.createObjectStore(outboxStore, { keyPath: "mutationId" });
    });
    request.addEventListener("success", () => {
      if (settled) request.result.close();
      else settle(Effect.succeed(request.result));
    });
    request.addEventListener("error", () =>
      settle(Effect.fail(storageError("open", request.error))),
    );
    request.addEventListener("blocked", () =>
      settle(Effect.fail(storageError("open", "The sync cache is held open by another tab"))),
    );
    return Effect.sync(() => {
      settled = true;
    });
  });

const toIndexEntry = (value: unknown): Option.Option<IndexEntry> =>
  Option.map(decodeRecord(value), (record) => ({
    key: record.key,
    scope: record.scope,
    tier: record.tier,
    bytes: record.bytes,
    lastUsedAt: record.lastUsedAt,
    ...(record.seq === undefined ? {} : { seq: record.seq }),
  }));

const decodeAll = <A>(value: unknown, decode: (item: unknown) => Option.Option<A>) =>
  (Array.isArray(value) ? value : []).flatMap((item) => Option.toArray(decode(item)));

const readAll = (
  requests: ReadonlyArray<IDBRequest>,
  done: (results: ReadonlyArray<unknown>) => void,
) => {
  let remaining = requests.length;
  for (const request of requests) {
    request.addEventListener("success", () => {
      remaining -= 1;
      if (remaining === 0) done(requests.map((settled) => settled.result));
    });
  }
};

const readStateIn = (tx: IDBTransaction, done: (state: DriverState) => void) =>
  readAll(
    [
      tx.objectStore(indexStore).getAll(),
      tx.objectStore(kvStore).get(metaKey),
      tx.objectStore(outboxStore).getAll(),
    ],
    ([index, meta, outbox]) =>
      done({
        index: decodeAll(index, toIndexEntry),
        meta: Option.getOrUndefined(decodeMeta(meta)),
        outbox: decodeAll(outbox, decodeOutboxEntry),
      }),
  );

interface Connection {
  readonly db: IDBDatabase;
  open: boolean;
}

const closeConnection = (connection: Connection) => {
  connection.open = false;
  connection.db.close();
};

const indexDriver = (
  connection: Connection,
  userPrefix: string,
  signOut: () => void,
): StorageDriver => {
  const transaction = <A>(
    operation: string,
    mode: IDBTransactionMode,
    body: (tx: IDBTransaction, set: (value: A) => void) => void,
  ) =>
    Effect.callback<A, SyncStorageError>((resume) => {
      if (!connection.open) {
        resume(Effect.fail(storageError(operation, "The sync cache was closed")));
        return;
      }
      const tx = begin(operation, () => connection.db.transaction(allStores, mode), resume);
      if (tx === undefined) return;
      let result: { readonly value: A } | undefined;
      tx.addEventListener("complete", () =>
        resume(
          result === undefined
            ? Effect.fail(storageError(operation, "Transaction completed without a result"))
            : Effect.succeed(result.value),
        ),
      );
      tx.addEventListener("abort", () => resume(Effect.fail(storageError(operation, tx.error))));
      tx.addEventListener("error", () => resume(Effect.fail(storageError(operation, tx.error))));
      begin(
        operation,
        () =>
          body(tx, (value) => {
            result = { value };
          }),
        resume,
      );
    });

  return {
    readSnapshot: transaction<DriverSnapshot>("readSnapshot", "readonly", (tx, set) =>
      readAll(
        [
          tx.objectStore(recordsStore).getAll(),
          tx.objectStore(kvStore).get(metaKey),
          tx.objectStore(outboxStore).getAll(),
        ],
        ([records, meta, outbox]) =>
          set({
            records: decodeAll(records, decodeRecord),
            meta: Option.getOrUndefined(decodeMeta(meta)),
            outbox: decodeAll(outbox, decodeOutboxEntry),
          }),
      ),
    ),
    readOutbox: transaction<ReadonlyArray<StoredOutboxEntry>>("readOutbox", "readonly", (tx, set) =>
      readAll([tx.objectStore(outboxStore).getAll()], ([outbox]) =>
        set(decodeAll(outbox, decodeOutboxEntry)),
      ),
    ),
    readState: transaction("readState", "readonly", (tx, set) => readStateIn(tx, set)),
    transact: (plan) =>
      transaction("transact", "readwrite", (tx, set) =>
        readStateIn(tx, (state) => {
          const [write, value] = plan(state);
          const records = tx.objectStore(recordsStore);
          const index = tx.objectStore(indexStore);
          const outbox = tx.objectStore(outboxStore);
          if (write.clearRecords) {
            records.clear();
            index.clear();
          }
          for (const key of write.deletes) {
            records.delete(key);
            index.delete(key);
          }
          for (const record of write.puts) {
            records.put(record);
            index.put({ ...record, value: null });
          }
          if (write.meta !== undefined) tx.objectStore(kvStore).put(write.meta, metaKey);
          for (const mutationId of write.outboxDeletes) outbox.delete(mutationId);
          for (const entry of write.outboxPuts) outbox.put(entry);
          set(value);
        }),
      ),
    wipeUser: Effect.sync(signOut).pipe(
      Effect.andThen(deleteMatching((name) => name.startsWith(userPrefix))),
    ),
  };
};

const controlChannel = (prefix: string) =>
  Effect.acquireRelease(
    Effect.sync(() =>
      typeof globalThis.BroadcastChannel === "function"
        ? Option.some(new BroadcastChannel(`${prefix}control`))
        : Option.none<BroadcastChannel>(),
    ),
    (channel) => Effect.sync(() => Option.map(channel, (opened) => opened.close())),
  );

export const indexedDbStorage = (options: {
  readonly namespace: StorageNamespace;
  readonly budget?: ClientMetadataBudget;
  readonly storagePrefix?: string;
}): Layer.Layer<SyncStorage, SyncStorageError> =>
  Layer.effect(
    SyncStorage,
    Effect.gen(function* () {
      const name = namespaceName(options.namespace, options.storagePrefix);
      const prefix = namespaceUserPrefix(options.namespace, options.storagePrefix);
      const staleNames = yield* listMatchingDatabases(
        (existing) => existing.startsWith(prefix) && existing !== name,
      );
      const migratedOutbox: Array<StoredOutboxEntry> = [];
      for (const staleName of staleNames) {
        migratedOutbox.push(...(yield* readLegacyOutbox(staleName)));
      }
      if (migratedOutbox.length === 0) {
        for (const staleName of staleNames) {
          yield* deleteDatabase(staleName);
        }
      }
      const connection = yield* Effect.uninterruptibleMask((restore) =>
        restore(openDatabase(name)).pipe(
          Effect.map((db): Connection => ({ db, open: true })),
          Effect.tap((opened) =>
            Effect.addFinalizer(() => Effect.sync(() => closeConnection(opened))),
          ),
        ),
      );
      if (migratedOutbox.length > 0) {
        yield* writeMigratedOutbox(connection.db, migratedOutbox);
        for (const staleName of staleNames) {
          yield* deleteDatabase(staleName);
        }
      }
      connection.db.addEventListener("versionchange", () => closeConnection(connection));
      const channel = yield* controlChannel(prefix);
      const onSignal = (event: MessageEvent) => {
        if (Option.isSome(decodeSignOut(event.data))) closeConnection(connection);
      };
      Option.map(channel, (control) => control.addEventListener("message", onSignal));
      const signOut = () => {
        Option.map(channel, (port) =>
          port.postMessage(SignOutSignal.make({ databasePrefix: prefix })),
        );
        closeConnection(connection);
      };
      return yield* makeSyncStorage({
        driver: indexDriver(connection, prefix, signOut),
        namespace: options.namespace,
        ...(options.budget === undefined ? {} : { budget: options.budget }),
      });
    }),
  );
