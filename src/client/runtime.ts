import {
  Clock,
  Context,
  Duration,
  Effect,
  FiberMap,
  FiberSet,
  Layer,
  Stream,
  type Schedule,
  type Schema,
  type Scope,
} from "effect";
import type { Atom, AtomRegistry } from "effect/reactivity";
import type { ClientMetadataBudget } from "../budget";
import {
  ClientId,
  SyncStreamId,
  syncSeqZero,
  type ScopeCursor,
  type ScopeId,
  type SyncPacket,
  type SyncScope,
} from "../protocol";
import * as MemoryServer from "./memory-server";
import {
  SyncTransportError,
  randomUuid,
  type MutationHandle,
  type MutationRejection,
  type PendingMutation,
  type StorageNamespace,
  type SyncStatus,
  type SyncStorageError,
} from "./model";
import {
  entitySyncStateAtom,
  makeOverlay,
  pendingIdsAtom,
  type EntitySyncState,
  type OverlayOptions,
  type PendingEntityState,
} from "./overlay";
import * as Outbox from "./outbox";
import { MutationOutbox, defaultRetrySchedule, type MutationInput } from "./outbox";
import { SyncStorage, makeMemoryDisk, memoryStorage, type MemoryDisk } from "./storage";
import * as Store from "./store";
import { SyncStore, type SyncStoreOptions } from "./store";
import { PeerChannel, SyncTransport, makeScopeRecovery, type PeerEvent } from "./transport";
import { toMutationInput, type SyncEntity, type SyncMutation } from "./typed";

export interface Interface {
  readonly entityAtom: (entity: string, id: string) => Atom.Atom<unknown>;
  readonly collectionAtom: (entity: string, scope?: SyncScope) => Atom.Atom<ReadonlyArray<unknown>>;
  readonly entity: <A, I>(definition: SyncEntity<A, I>, id: string) => Atom.Atom<A | undefined>;
  readonly collection: <A, I>(
    definition: SyncEntity<A, I>,
    scope?: SyncScope,
  ) => Atom.Atom<ReadonlyArray<A>>;
  readonly statusAtom: Atom.Atom<SyncStatus>;
  readonly status: Effect.Effect<SyncStatus>;
  readonly scopeHydrated: (scope: ScopeId) => Atom.Atom<boolean>;
  readonly acquireScope: (scope: ScopeId) => Effect.Effect<void, never, Scope.Scope>;
  readonly prefetchScope: (scope: ScopeId) => Effect.Effect<void>;
  readonly scopeEvictions: Stream.Stream<ScopeId>;
  readonly overlayCollection: <A extends { readonly id: string }, I>(
    definition: SyncEntity<A, I>,
    scope: string | null | undefined,
    source: Atom.Atom<ReadonlyArray<A>>,
    options?: OverlayOptions<A>,
  ) => Atom.Atom<ReadonlyArray<A>>;
  readonly pendingIds: (
    entity: string,
    scope?: string | null,
  ) => Atom.Atom<ReadonlyMap<string, PendingEntityState>>;
  readonly entitySyncState: (entity: string, id: string) => Atom.Atom<EntitySyncState>;
  readonly mutate: (input: MutationInput) => Effect.Effect<MutationHandle, SyncStorageError>;
  readonly mutateTyped: <P, I>(
    definition: SyncMutation<P, I>,
    payload: P,
  ) => Effect.Effect<MutationHandle, SyncStorageError | Schema.SchemaError>;
  readonly pending: Effect.Effect<ReadonlyArray<PendingMutation>>;
  readonly rejections: Stream.Stream<MutationRejection>;
  readonly flush: Effect.Effect<void>;
  readonly signOut: Effect.Effect<void, SyncStorageError>;
}

const streamEnded = new SyncTransportError({
  reason: "disconnected",
  message: "Sync stream ended",
});

const defaultPrefetchFreshMs = Duration.toMillis(Duration.seconds(15));
const defaultScopeLinger = Duration.seconds(60);
const defaultMaxLingeredScopes = 8;

export interface SyncClientOptions {
  readonly reconnectSchedule?: Schedule.Schedule<unknown, SyncTransportError>;
  readonly initialScopes?: Effect.Effect<ReadonlyArray<ScopeId>>;
  readonly prefetchFreshMs?: number;
  readonly scopeLinger?: Duration.Input;
  readonly maxLingeredScopes?: number;
}

const memoized = <A>(cache: Map<string, A>, key: string, make: () => A): A => {
  const known = cache.get(key);
  if (known !== undefined) return known;
  const created = make();
  cache.set(key, created);
  return created;
};

export const makeSyncClient = Effect.fnUntraced(function* (options: SyncClientOptions = {}) {
  const store = yield* SyncStore;
  const outbox = yield* MutationOutbox;
  const transport = yield* SyncTransport;
  const peers = yield* PeerChannel;
  const storage = yield* SyncStorage;
  const reconnectSchedule = options.reconnectSchedule ?? defaultRetrySchedule;
  const prefetchFreshMs = options.prefetchFreshMs ?? defaultPrefetchFreshMs;
  const scopeLinger = Duration.fromInputUnsafe(options.scopeLinger ?? defaultScopeLinger);
  const maxLingeredScopes = Math.max(0, options.maxLingeredScopes ?? defaultMaxLingeredScopes);

  const recovery = makeScopeRecovery();
  const activeScopeCounts = new Map<ScopeId, number>();
  const inFlightPrefetches = new Set<ScopeId>();
  const lastPrefetchedAt = new Map<ScopeId, number>();
  let currentStreamId: SyncStreamId | null = null;
  let streamLive = false;
  let streamScopes = new Set<ScopeId>();

  yield* store.setCanonicalWriter(yield* peers.isLeader);
  yield* store.hydrate;

  const currentActiveCursors = Effect.gen(function* () {
    const scopes = Array.from(activeScopeCounts.keys());
    const initial = options.initialScopes === undefined ? [] : yield* options.initialScopes;
    for (const scope of initial) {
      if (!scopes.includes(scope)) scopes.push(scope);
    }
    const cursors: Array<ScopeCursor> = [];
    for (const scope of scopes) {
      cursors.push({ scope, sinceSeq: yield* store.scopeSeq(scope) });
    }
    return cursors;
  });

  const sendSubscriptions = (streamId: SyncStreamId, scopes: ReadonlyArray<ScopeId>) =>
    Effect.forEach(
      scopes,
      (scope) =>
        Effect.gen(function* () {
          const subscribe = transport.subscribeScope;
          if (subscribe === undefined || currentStreamId !== streamId) return;
          const sinceSeq = yield* store.scopeSeq(scope);
          yield* recovery.control(streamId, subscribe(streamId, scope, sinceSeq));
        }),
      { discard: true },
    );

  const claimForStream = (scopes: Iterable<ScopeId>): ReadonlyArray<ScopeId> => {
    const claimed: Array<ScopeId> = [];
    for (const scope of scopes) {
      if (streamScopes.has(scope)) continue;
      streamScopes.add(scope);
      claimed.push(scope);
    }
    return claimed;
  };

  const subscribeLateScopes = Effect.suspend(() => {
    const streamId = currentStreamId;
    if (streamId === null) return Effect.void;
    const late = claimForStream(activeScopeCounts.keys());
    return late.length === 0
      ? Effect.void
      : FiberSet.run(fibers, sendSubscriptions(streamId, late)).pipe(Effect.asVoid);
  });

  const hydratedStreamScopes = Effect.suspend(() =>
    Effect.filter(Array.from(streamScopes), (scope) =>
      Effect.map(store.scopeSeq(scope), (seq) => seq > syncSeqZero),
    ),
  );

  const applyPacket = (packet: SyncPacket) =>
    packet._tag !== "Bootstrap"
      ? store.apply(packet)
      : Effect.gen(function* () {
          const hydrated = yield* hydratedStreamScopes;
          yield* store.apply(packet);
          const dropped = yield* Effect.filter(hydrated, (scope) =>
            Effect.map(store.scopeSeq(scope), (seq) => seq === syncSeqZero),
          );
          const streamId = currentStreamId;
          if (dropped.length === 0 || streamId === null) return;
          yield* FiberSet.run(fibers, sendSubscriptions(streamId, dropped));
        });

  const connection = Stream.unwrap(
    Effect.gen(function* () {
      const resumeSeq = yield* store.resumeSeq;
      const activeScopes = yield* currentActiveCursors;
      const streamId = SyncStreamId.make(yield* randomUuid);
      currentStreamId = streamId;
      streamLive = false;
      streamScopes = new Set(activeScopes.map((cursor) => cursor.scope));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          if (currentStreamId === streamId) {
            currentStreamId = null;
            streamLive = false;
          }
        }),
      );
      return recovery.watch(streamId, transport.stream(resumeSeq, { streamId, activeScopes }));
    }),
  ).pipe(
    Stream.concat(Stream.fail(streamEnded)),
    Stream.tap(applyPacket),
    Stream.onFirst(() =>
      Effect.sync(() => {
        streamLive = true;
      }).pipe(
        Effect.andThen(subscribeLateScopes),
        Effect.andThen(store.setConnection("live")),
        Effect.andThen(outbox.wake),
      ),
    ),
    Stream.tapError((error) =>
      Effect.sync(() => {
        streamLive = false;
      }).pipe(
        Effect.andThen(
          store.setConnection(error.reason === "offline" ? "offline" : "reconnecting"),
        ),
      ),
    ),
    Stream.retry(reconnectSchedule),
    Stream.runDrain,
    Effect.ignore,
  );

  const fibers = yield* FiberSet.make();
  const lingerFibers = yield* FiberMap.make<ScopeId>();
  const lingering = new Set<ScopeId>();
  let closed = false;
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      closed = true;
      lingering.clear();
    }),
  );

  const unsubscribe = (scope: ScopeId) =>
    Effect.suspend(() => {
      if (activeScopeCounts.has(scope) || !streamScopes.delete(scope)) return Effect.void;
      const streamId = currentStreamId;
      if (transport.unsubscribeScope === undefined || streamId === null) return Effect.void;
      return recovery.control(streamId, transport.unsubscribeScope(streamId, scope));
    });

  const cancelLinger = (scope: ScopeId) =>
    Effect.suspend(() => {
      if (!lingering.delete(scope)) return Effect.void;
      return FiberMap.remove(lingerFibers, scope);
    });

  const clearLingers = Effect.suspend(() => {
    lingering.clear();
    return FiberMap.clear(lingerFibers);
  });

  const linger = (scope: ScopeId) =>
    Effect.gen(function* () {
      if (closed) return;
      if (maxLingeredScopes === 0 || Duration.isZero(scopeLinger)) {
        yield* unsubscribe(scope);
        return;
      }
      lingering.delete(scope);
      lingering.add(scope);
      while (lingering.size > maxLingeredScopes) {
        const oldest = lingering.values().next().value;
        if (oldest === undefined) break;
        yield* cancelLinger(oldest);
        yield* unsubscribe(oldest);
      }
      yield* FiberMap.run(
        lingerFibers,
        scope,
        Effect.sleep(scopeLinger).pipe(
          Effect.andThen(
            Effect.suspend(() => {
              lingering.delete(scope);
              return unsubscribe(scope);
            }),
          ),
        ),
      );
    });

  yield* Effect.forkScoped(
    Stream.runForEach(store.scopeEvictions, (scope) =>
      cancelLinger(scope).pipe(
        Effect.andThen(
          Effect.sync(() => {
            if (!activeScopeCounts.has(scope)) streamScopes.delete(scope);
          }),
        ),
      ),
    ),
  );

  const stop = Effect.gen(function* () {
    yield* store.setCanonicalWriter(false);
    yield* clearLingers;
    yield* store.reset;
    yield* FiberSet.clear(fibers);
    yield* peers.shutdown;
  });

  const signedOutElsewhere = stop.pipe(Effect.andThen(store.setConnection("offline")));

  const onPeer = (event: PeerEvent) =>
    event._tag === "SignedOut" ? signedOutElsewhere : outbox.handlePeer(event);

  yield* Effect.forkScoped(Stream.runForEach(peers.events, onPeer));
  yield* FiberSet.run(fibers, connection);
  yield* FiberSet.run(fibers, outbox.run);

  const acquireScope = (scope: ScopeId) =>
    Effect.acquireRelease(
      Effect.gen(function* () {
        yield* store.touchScope(scope);
        yield* cancelLinger(scope);
        const count = (activeScopeCounts.get(scope) ?? 0) + 1;
        activeScopeCounts.set(scope, count);
        const streamId = currentStreamId;
        if (count === 1 && streamLive && streamId !== null) {
          yield* sendSubscriptions(streamId, claimForStream([scope]));
        }
      }),
      () =>
        Effect.gen(function* () {
          const next = (activeScopeCounts.get(scope) ?? 1) - 1;
          if (next > 0) {
            activeScopeCounts.set(scope, next);
            return;
          }
          activeScopeCounts.delete(scope);
          if (!streamScopes.has(scope)) return;
          yield* linger(scope);
        }),
    );

  const prefetchScope = (scope: ScopeId) =>
    Effect.gen(function* () {
      const fetchScope = transport.prefetchScope;
      if (fetchScope === undefined) return;
      if (inFlightPrefetches.has(scope)) return;
      const now = yield* Clock.currentTimeMillis;
      const recent = lastPrefetchedAt.get(scope);
      if (
        recent !== undefined &&
        now - recent < prefetchFreshMs &&
        (yield* store.scopeSeq(scope)) > 0
      ) {
        return;
      }
      if (activeScopeCounts.has(scope) && streamLive) return;
      inFlightPrefetches.add(scope);
      yield* Effect.gen(function* () {
        const sinceSeq = yield* store.scopeSeq(scope);
        const result = yield* fetchScope(scope, sinceSeq);
        lastPrefetchedAt.set(scope, yield* Clock.currentTimeMillis);
        if (result._tag === "ScopeHydrate" || result.deltas.length > 0 || result.syncSeq > 0) {
          yield* store.apply(result);
        }
      }).pipe(
        Effect.ignore,
        Effect.ensuring(
          Effect.sync(() => {
            inFlightPrefetches.delete(scope);
          }),
        ),
      );
    });

  const signOut = Effect.fn("SyncClient.signOut")(function* () {
    yield* stop;
    yield* storage.wipeUser;
    yield* store.setConnection("offline");
  });

  const pendingIdsCache = new Map<string, Atom.Atom<ReadonlyMap<string, PendingEntityState>>>();
  const syncStateCache = new Map<string, Atom.Atom<EntitySyncState>>();

  return SyncClient.of({
    entityAtom: store.entityAtom,
    collectionAtom: store.collectionAtom,
    entity: (definition, id) => definition.entityView(store.entityAtom(definition.kind, id)),
    collection: (definition, scope) =>
      definition.collectionView(store.collectionAtom(definition.kind, scope)),
    statusAtom: store.statusAtom,
    status: store.status,
    scopeHydrated: store.scopeHydrated,
    acquireScope,
    prefetchScope,
    scopeEvictions: store.scopeEvictions,
    overlayCollection: (definition, scope, source, overlay) =>
      makeOverlay(definition, scope, source, store.outboxAtom, overlay),
    pendingIds: (entity, scope) =>
      memoized(
        pendingIdsCache,
        `${entity}\u0000${scope === undefined ? "\u0002" : (scope ?? "\u0001")}`,
        () => pendingIdsAtom(store.outboxAtom, entity, scope, store.scopeOf),
      ),
    entitySyncState: (entity, id) =>
      memoized(syncStateCache, `${entity}\u0000${id}`, () =>
        entitySyncStateAtom(store.outboxAtom, entity, id, store.scopeOf),
      ),
    mutate: outbox.mutate,
    mutateTyped: (definition, payload) =>
      Effect.flatMap(toMutationInput(definition, payload), outbox.mutate),
    pending: outbox.pending,
    rejections: outbox.rejections,
    flush: store.flush,
    signOut: signOut(),
  });
});

const clientLayer = (
  options: SyncClientOptions,
): Layer.Layer<
  SyncClient,
  SyncStorageError,
  SyncStore | MutationOutbox | SyncTransport | PeerChannel | SyncStorage
> => Layer.effect(SyncClient, makeSyncClient(options));

export interface SyncClientStackOptions extends SyncClientOptions {
  readonly clientId: ClientId;
  readonly store?: SyncStoreOptions;
  readonly retrySchedule?: Schedule.Schedule<unknown, SyncTransportError>;
  readonly answerDeadline?: Duration.Input;
}

const stackLayer = (
  options: SyncClientStackOptions,
): Layer.Layer<
  SyncClient | SyncStore | MutationOutbox,
  SyncStorageError,
  SyncTransport | PeerChannel | SyncStorage | AtomRegistry.AtomRegistry
> =>
  clientLayer(options).pipe(
    Layer.provideMerge(
      Outbox.layer({
        clientId: options.clientId,
        ...(options.retrySchedule === undefined ? {} : { retrySchedule: options.retrySchedule }),
        ...(options.answerDeadline === undefined ? {} : { answerDeadline: options.answerDeadline }),
      }),
    ),
    Layer.provideMerge(Store.layer(options.store)),
  );

export interface MemoryClientOptions extends Partial<SyncClientStackOptions> {
  readonly namespace?: StorageNamespace;
  readonly disk?: MemoryDisk;
  readonly budget?: ClientMetadataBudget;
  readonly server?: MemoryServer.Interface;
}

export const defaultMemoryNamespace: StorageNamespace = {
  appNamespace: "memory",
  userId: "user",
  schemaVersion: 1,
};

const memoryLayer = (
  options: MemoryClientOptions = {},
): Layer.Layer<
  SyncClient | SyncStore | MutationOutbox | SyncStorage | MemoryServer.MemorySyncServer,
  SyncStorageError,
  AtomRegistry.AtomRegistry
> => {
  const server =
    options.server === undefined
      ? MemoryServer.layer
      : Layer.merge(
          Layer.succeed(MemoryServer.MemorySyncServer, options.server),
          MemoryServer.transportLayer(options.server),
        );
  const storage = memoryStorage({
    disk: options.disk ?? makeMemoryDisk(),
    namespace: options.namespace ?? defaultMemoryNamespace,
    ...(options.budget === undefined ? {} : { budget: options.budget }),
  });
  return stackLayer({
    ...options,
    clientId: options.clientId ?? ClientId.make("memory-client"),
  }).pipe(Layer.provideMerge(Layer.mergeAll(server, storage, PeerChannel.none)));
};

export class SyncClient extends Context.Service<SyncClient, Interface>()(
  "refect/client/SyncClient",
) {
  static readonly layer = clientLayer;
  static readonly layerStack = stackLayer;
  static readonly layerMemory = memoryLayer;
}
