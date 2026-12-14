import {
  Clock,
  Context,
  Deferred,
  Duration,
  Effect,
  Layer,
  Option,
  PubSub,
  Queue,
  Schema,
  Semaphore,
  Stream,
} from "effect";
import { Atom, AtomRegistry } from "effect/reactivity";
import {
  ScopeId,
  syncSeqZero,
  type ClientId,
  type MutationId,
  type SyncDelta,
  type SyncPacket,
  type SyncRecord,
  type SyncScope,
  type SyncSeq,
} from "../protocol";
import {
  outboxIdle,
  patchKey,
  recordKey,
  sameHealth,
  toSyncRecord,
  type CascadedMutation,
  type ConnectionState,
  type DispatchPhase,
  type EntityRef,
  type HydratedScopesMap,
  type MutationRejection,
  type MutationSettlement,
  type OptimisticPatch,
  type OutboxHealth,
  type PendingMutation,
  type RecordTier,
  type ScopeCheckpoint,
  type SyncMeta,
  type SyncStatus,
  type StoredOutboxEntry,
  type SyncStorageError,
} from "./model";
import {
  blocks,
  dependentsOf,
  isOpen,
  type OutboxOp,
  type OutboxRequest,
  type SettledRow,
} from "./outbox-plan";
import { SyncStorage, type CommitRequest, type CommitResult, type OutboxState } from "./storage";

export interface OutboxEntry {
  readonly mutation: PendingMutation;
  readonly appliedAtSeq: SyncSeq | null;
}

export interface LandingEntry {
  readonly mutationId: MutationId;
  readonly patches: ReadonlyArray<OptimisticPatch>;
  readonly creates: ReadonlyArray<EntityRef>;
  readonly appliedAtSeq: SyncSeq;
  readonly landedAt: number;
}

export interface OutboxView {
  readonly entries: ReadonlyArray<OutboxEntry>;
  readonly landing: ReadonlyArray<LandingEntry>;
  readonly phases: ReadonlyMap<MutationId, DispatchPhase>;
}

export interface RejectionNotice {
  readonly rejection: MutationRejection;
  readonly origin: ClientId;
}

export interface EnqueueResult {
  readonly settled: Effect.Effect<MutationSettlement>;
}

export interface Interface {
  readonly entityAtom: (entity: string, id: string) => Atom.Atom<unknown>;
  readonly collectionAtom: (entity: string, scope?: SyncScope) => Atom.Atom<ReadonlyArray<unknown>>;
  readonly statusAtom: Atom.Atom<SyncStatus>;
  readonly outboxAtom: Atom.Atom<OutboxView>;
  readonly scopeOf: (entity: string, id: string) => string | null | undefined;
  readonly hydrate: Effect.Effect<SyncStatus, SyncStorageError>;
  readonly apply: (packet: SyncPacket) => Effect.Effect<void>;
  readonly status: Effect.Effect<SyncStatus>;
  readonly resumeSeq: Effect.Effect<SyncSeq>;
  readonly scopeSeq: (scope: ScopeId) => Effect.Effect<SyncSeq>;
  readonly scopeHydrated: (scope: ScopeId) => Atom.Atom<boolean>;
  readonly touchScope: (scope: ScopeId) => Effect.Effect<void>;
  readonly entries: Effect.Effect<ReadonlyArray<OutboxEntry>>;
  readonly claimReady: Effect.Effect<ReadonlyArray<OutboxEntry>>;
  readonly release: (mutationId: MutationId) => Effect.Effect<void>;
  readonly park: (mutationId: MutationId) => Effect.Effect<void>;
  readonly unpark: Effect.Effect<void>;
  readonly outboxChanged: Effect.Effect<void>;
  readonly enqueue: (mutation: PendingMutation) => Effect.Effect<EnqueueResult, SyncStorageError>;
  readonly reconcile: Effect.Effect<ReadonlyArray<SettledRow>, SyncStorageError>;
  readonly reconcileDue: Effect.Effect<void>;
  readonly reconcileInterval: Duration.Duration;
  readonly markSent: (
    mutationIds: ReadonlyArray<MutationId>,
  ) => Effect.Effect<ReadonlyArray<MutationId>, SyncStorageError>;
  readonly settle: (
    mutationId: MutationId,
    settlement: MutationSettlement,
  ) => Effect.Effect<ReadonlyArray<SettledRow>, SyncStorageError>;
  readonly claim: (mutationId: MutationId) => Effect.Effect<void>;
  readonly notices: Effect.Effect<RejectionNotice>;
  readonly publishRejection: (rejection: MutationRejection) => Effect.Effect<void>;
  readonly setPhase: (mutationId: MutationId, phase: DispatchPhase) => Effect.Effect<void>;
  readonly setConnection: (connection: ConnectionState) => Effect.Effect<void>;
  readonly awaitSettled: (mutationId: MutationId) => Effect.Effect<void>;
  readonly unsettled: (mutationId: MutationId) => Effect.Effect<boolean>;
  readonly setCanonicalWriter: (writer: boolean) => Effect.Effect<void>;
  readonly scopeEvictions: Stream.Stream<ScopeId>;
  readonly setSiblings: (siblings: boolean) => Effect.Effect<void>;
  readonly rejections: Stream.Stream<MutationRejection>;
  readonly flush: Effect.Effect<void>;
  readonly reset: Effect.Effect<void>;
}

export interface SyncStoreOptions {
  readonly persistDelay?: Duration.Input;
  readonly slowThreshold?: Duration.Input;
  readonly landingTtl?: Duration.Input;
  readonly landingLimit?: number;
  readonly tierOf?: (record: SyncRecord) => RecordTier;
  readonly canonicalWriter?: boolean;
  readonly bootstrapGeneration?: number;
}

const nullScope = "\u0001";
const allScopes = "\u0002";

export const collectionKey = (entity: string, scope?: SyncScope): string =>
  `${entity}\u0000${scope === undefined ? allScopes : (scope ?? nullScope)}`;

const byId = (a: SyncRecord, b: SyncRecord) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);

const sameElements = (a: ReadonlyArray<unknown>, b: ReadonlyArray<unknown>) =>
  a.length === b.length && a.every((value, index) => value === b[index]);

const defaultTierOf = (record: SyncRecord): RecordTier => (record.scope === null ? 0 : 1);

const maxPersistRetryMillis = 30_000;

const staleGeneration = (generation: number | undefined, meta: SyncMeta) =>
  generation !== undefined && meta.bootstrapGeneration !== generation;

const maxSeq = (a: SyncSeq, b: SyncSeq): SyncSeq => (a >= b ? a : b);

const decodeScopeOption = Schema.decodeUnknownOption(ScopeId);

const isPlainRecord = (value: unknown): value is Record<string, unknown> => {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
};

const addToIndex = (index: Map<string, Set<string>>, group: string, key: string) => {
  const members = index.get(group) ?? new Set<string>();
  members.add(key);
  index.set(group, members);
};
const removeFromIndex = (index: Map<string, Set<string>>, group: string, key: string) => {
  const members = index.get(group);
  if (members === undefined) return;
  members.delete(key);
  if (members.size === 0) index.delete(group);
};

interface DirtyDelete {
  readonly seq: SyncSeq;
  readonly force: boolean;
  readonly scope: SyncScope;
}

interface DirtyState {
  replaceAll: boolean;
  allowRegression: boolean;
  readonly puts: Map<string, boolean>;
  readonly deletes: Map<string, DirtyDelete>;
  meta: boolean;
}

interface PendingCommit {
  readonly request: CommitRequest;
  readonly replaceAll: boolean;
  readonly allowRegression: boolean;
  readonly puts: ReadonlyArray<readonly [string, boolean]>;
  readonly deletes: ReadonlyArray<readonly [string, DirtyDelete]>;
}

export const defaultSlowThreshold = Duration.seconds(30);

export const defaultLandingTtl = Duration.seconds(30);

const settledAs = (settlement: MutationSettlement) => Effect.succeed(settlement);

const evictedRejection = { code: "scope_evicted", message: "Access to this scope was revoked" };

const rejectionOf = (
  settlement: MutationSettlement,
):
  | { readonly code: string; readonly message: string; readonly causedBy?: MutationId }
  | undefined => {
  switch (settlement._tag) {
    case "Rejected":
      return settlement;
    case "Evicted":
      return evictedRejection;
    default:
      return undefined;
  }
};

const idOf = (entry: OutboxEntry): MutationId => entry.mutation.envelope.mutationId;

const cancelled: MutationSettlement = { _tag: "Cancelled" };

const asCascaded = (entry: OutboxEntry): CascadedMutation => ({
  mutationId: entry.mutation.envelope.mutationId,
  kind: entry.mutation.envelope.kind,
  patches: entry.mutation.patches,
});

const inServerOrder = (entries: ReadonlyArray<OutboxEntry>): ReadonlyArray<OutboxEntry> => {
  const applied = entries.flatMap((entry) =>
    entry.appliedAtSeq === null ? [] : [{ entry, seq: entry.appliedAtSeq }],
  );
  if (applied.length === 0) return entries;
  return [
    ...applied.toSorted((a, b) => a.seq - b.seq).map(({ entry }) => entry),
    ...entries.filter((entry) => entry.appliedAtSeq === null),
  ];
};

const landingOf = (
  mutation: PendingMutation,
  appliedAtSeq: SyncSeq,
  landedAt: number,
): LandingEntry => ({
  mutationId: mutation.envelope.mutationId,
  patches: mutation.patches,
  creates: mutation.creates ?? [],
  appliedAtSeq,
  landedAt,
});

export const makeSyncStore = Effect.fnUntraced(function* (options: SyncStoreOptions = {}) {
  const storage = yield* SyncStorage;
  const registry = yield* AtomRegistry.AtomRegistry;
  const tierOf = options.tierOf ?? defaultTierOf;
  const persistDelay = Duration.fromInputUnsafe(options.persistDelay ?? Duration.millis(100));
  const slowMillis = Duration.toMillis(
    Duration.fromInputUnsafe(options.slowThreshold ?? defaultSlowThreshold),
  );
  const landingMillis = Duration.toMillis(
    Duration.fromInputUnsafe(options.landingTtl ?? defaultLandingTtl),
  );
  const landingLimit = options.landingLimit ?? 256;
  const reconcileInterval = Duration.millis(landingMillis / 4);

  const base = new Map<string, SyncRecord>();
  const baseSeqs = new Map<string, SyncSeq>();
  const baseByScope = new Map<ScopeId, Set<string>>();
  const hydratedScopes = new Map<ScopeId, ScopeCheckpoint>();
  const memoryOnlyScopes = new Set<ScopeId>();
  const pendingDeletes = new Map<ScopeId, Map<string, SyncSeq>>();
  const newerThan = (key: string, scope: SyncScope, seq: SyncSeq) =>
    (baseSeqs.get(key) ?? syncSeqZero) > seq ||
    (scope !== null && (pendingDeletes.get(scope)?.get(key) ?? syncSeqZero) > seq);
  const coverScope = (scope: ScopeId, seq: SyncSeq, now: number) => {
    hydratedScopes.set(scope, { seq, lastUsedAt: now });
    const deletes = pendingDeletes.get(scope);
    if (deletes === undefined) return;
    for (const [key, at] of deletes) if (at <= seq) deletes.delete(key);
    if (deletes.size === 0) pendingDeletes.delete(scope);
  };
  const revokedScopes = new Map<ScopeId, SyncSeq>();
  const effective = new Map<string, SyncRecord>();
  const collections = new Map<string, Set<string>>();
  const collectionCache = new Map<string, ReadonlyArray<unknown>>();
  const materializedEntities = new Set<string>();
  const materializedCollections = new Set<string>();
  const materializedScopeFlags = new Map<ScopeId, boolean>();
  let entries: ReadonlyArray<OutboxEntry> = [];
  const inFlight = new Set<MutationId>();
  const parked = new Set<MutationId>();
  const outboxLock = yield* Semaphore.make(1);
  let status: SyncStatus = {
    hydrated: false,
    syncSeq: syncSeqZero,
    connection: "connecting",
    pendingMutations: 0,
    outbox: outboxIdle,
  };
  let open = true;
  let writer = options.canonicalWriter ?? true;
  let baseIncomplete = false;
  const tracked = new Set<MutationId>();
  const settlementWaiters = new Map<MutationId, Deferred.Deferred<MutationSettlement>>();
  let settledSincePublish: Array<
    readonly [Deferred.Deferred<MutationSettlement>, MutationSettlement]
  > = [];
  const claims = new Set<MutationId>();
  const origins = new Set<MutationId>();
  const noticeQueue = yield* Queue.unbounded<RejectionNotice>();
  let siblings = false;
  let caughtUpSeq: SyncSeq = syncSeqZero;
  let coverageGap = false;
  const retired = new Set<MutationId>();
  const announced = new Set<MutationId>();
  const unpersisted = new Map<MutationId, MutationSettlement>();
  const phases = new Map<MutationId, DispatchPhase>();
  let landing: ReadonlyArray<LandingEntry> = [];
  let outboxView: OutboxView = { entries, landing, phases: new Map() };
  let phasesChanged = false;
  const landingSignal = yield* Queue.sliding<void>(1);
  const rejectionHub = yield* PubSub.unbounded<MutationRejection>();
  let rejectionListeners = 0;
  let unheardRejections: Array<MutationRejection> = [];
  const reconcileSignal = yield* Queue.sliding<void>(1);
  const healthChanged = yield* Queue.sliding<void>(1);
  const outboxSignal = yield* Queue.sliding<void>(1);
  const raisedSignals = new Set<Queue.Queue<void>>();
  let pendingNotices: Array<RejectionNotice> = [];
  let pendingRejections: Array<MutationRejection> = [];
  let pendingEvictions: Array<ScopeId> = [];
  const dirty: DirtyState = {
    replaceAll: false,
    allowRegression: false,
    puts: new Map(),
    deletes: new Map(),
    meta: false,
  };

  const collectionValue = (group: string): ReadonlyArray<unknown> => {
    const records: Array<SyncRecord> = [];
    for (const key of collections.get(group) ?? []) {
      const record = effective.get(key);
      if (record !== undefined) records.push(record);
    }
    const next = records.toSorted(byId).map((record) => record.value);
    const previous = collectionCache.get(group);
    if (previous !== undefined && sameElements(previous, next)) return previous;
    collectionCache.set(group, next);
    return next;
  };

  const entityFamily = Atom.family((key: string) =>
    Atom.writable<unknown, unknown>(
      (get) => {
        materializedEntities.add(key);
        get.addFinalizer(() => materializedEntities.delete(key));
        return effective.get(key)?.value;
      },
      (ctx, value) => ctx.setSelf(value),
    ),
  );

  const collectionFamily = Atom.family((group: string) =>
    Atom.writable<ReadonlyArray<unknown>, ReadonlyArray<unknown>>(
      (get) => {
        materializedCollections.add(group);
        get.addFinalizer(() => {
          materializedCollections.delete(group);
          collectionCache.delete(group);
        });
        return collectionValue(group);
      },
      (ctx, value) => ctx.setSelf(value),
    ),
  );

  const scopeHydratedFamily = Atom.family((scope: ScopeId) =>
    Atom.writable<boolean, boolean>(
      (get) => {
        const hydrated = hydratedScopes.has(scope);
        materializedScopeFlags.set(scope, hydrated);
        get.addFinalizer(() => materializedScopeFlags.delete(scope));
        return hydrated;
      },
      (ctx, value) => ctx.setSelf(value),
    ),
  );

  const refreshScopeFlags = () => {
    for (const [scope, shown] of materializedScopeFlags) {
      const hydrated = hydratedScopes.has(scope);
      if (hydrated === shown) continue;
      materializedScopeFlags.set(scope, hydrated);
      registry.set(scopeHydratedFamily(scope), hydrated);
    }
  };

  const statusAtom = Atom.writable<SyncStatus, SyncStatus>(
    () => status,
    (ctx, value) => ctx.setSelf(value),
  ).pipe(Atom.keepAlive);

  const outboxAtom = Atom.writable<OutboxView, OutboxView>(
    () => outboxView,
    (ctx, value) => ctx.setSelf(value),
  ).pipe(Atom.keepAlive);

  const refreshOutboxView = () => {
    if (outboxView.entries === entries && outboxView.landing === landing && !phasesChanged) {
      return;
    }
    phasesChanged = false;
    outboxView = { entries, landing, phases: new Map(phases) };
    registry.set(outboxAtom, outboxView);
  };

  let folded: {
    readonly from: ReadonlyArray<OutboxEntry>;
    readonly order: ReadonlyArray<OutboxEntry>;
  } = {
    from: entries,
    order: entries,
  };
  const foldOrder = (): ReadonlyArray<OutboxEntry> => {
    if (folded.from !== entries) folded = { from: entries, order: inServerOrder(entries) };
    return folded.order;
  };

  const foldEffective = (key: string): SyncRecord | undefined => {
    let current = base.get(key);
    for (const entry of foldOrder()) {
      for (const patch of entry.mutation.patches) {
        if (patchKey(patch) !== key) continue;
        switch (patch._tag) {
          case "Delete":
            current = undefined;
            break;
          case "Upsert":
            current = {
              entity: patch.entity,
              id: patch.id,
              scope: patch.scope,
              value: patch.value,
              updatedAt: current?.updatedAt ?? entry.mutation.envelope.createdAt,
            };
            break;
          case "Merge":
            if (current !== undefined && isPlainRecord(current.value)) {
              current = {
                entity: current.entity,
                id: current.id,
                scope: patch.scope !== undefined ? patch.scope : current.scope,
                value: { ...current.value, ...patch.fields },
                updatedAt: current.updatedAt,
              };
            }
            break;
        }
      }
    }
    const previous = effective.get(key);
    if (
      current !== undefined &&
      previous !== undefined &&
      previous.value === current.value &&
      previous.scope === current.scope
    ) {
      return previous;
    }
    return current;
  };

  const oldestUnanswered = (): number | null => {
    let oldest: number | null = null;
    for (const entry of entries) {
      if (entry.appliedAtSeq !== null) continue;
      const createdAt = entry.mutation.envelope.createdAt;
      if (oldest === null || createdAt < oldest) oldest = createdAt;
    }
    return oldest;
  };

  const healthOf = (connection: ConnectionState, now: number): OutboxHealth => {
    let pendingCount = 0;
    let oldestAt = Number.POSITIVE_INFINITY;
    let retrying = false;
    for (const entry of entries) {
      if (entry.appliedAtSeq !== null) continue;
      pendingCount += 1;
      oldestAt = Math.min(oldestAt, entry.mutation.envelope.createdAt);
      if (phases.get(entry.mutation.envelope.mutationId) === "retrying") retrying = true;
    }
    if (pendingCount === 0) return outboxIdle;
    if (now < oldestAt + slowMillis) {
      return { _tag: "Syncing", pendingCount, oldestAt };
    }
    const reason = connection !== "live" ? "offline" : retrying ? "retrying" : "slow";
    return { _tag: "Delayed", pendingCount, oldestAt, reason };
  };

  const publish = (now: number, changed: Iterable<string>, patch: Partial<SyncStatus> = {}) => {
    const changedEntities: Array<string> = [];
    const changedCollections = new Set<string>();
    for (const key of changed) {
      const previous = effective.get(key);
      const next = foldEffective(key);
      if (previous === next) continue;
      if (previous !== undefined) {
        for (const group of [
          collectionKey(previous.entity, previous.scope),
          collectionKey(previous.entity),
        ]) {
          removeFromIndex(collections, group, key);
          changedCollections.add(group);
        }
      }
      if (next === undefined) {
        effective.delete(key);
      } else {
        effective.set(key, next);
        for (const group of [collectionKey(next.entity, next.scope), collectionKey(next.entity)]) {
          addToIndex(collections, group, key);
          changedCollections.add(group);
        }
      }
      changedEntities.push(key);
    }
    const connection = patch.connection ?? status.connection;
    const nextStatus: SyncStatus = {
      ...status,
      ...patch,
      pendingMutations: entries.length,
      outbox: healthOf(connection, now),
    };
    raisedSignals.add(healthChanged);
    raisedSignals.add(outboxSignal);
    Atom.batch(() => {
      for (const key of changedEntities) {
        if (materializedEntities.has(key)) {
          registry.set(entityFamily(key), effective.get(key)?.value);
        }
      }
      for (const group of changedCollections) {
        if (!materializedCollections.has(group)) {
          collectionCache.delete(group);
          continue;
        }
        const previous = collectionCache.get(group);
        const next = collectionValue(group);
        if (previous !== next) registry.set(collectionFamily(group), next);
      }
      refreshScopeFlags();
      setStatus(nextStatus);
      refreshOutboxView();
    });
  };

  const flushSignals = Effect.suspend(() => {
    const signals = Array.from(raisedSignals);
    raisedSignals.clear();
    const notices = pendingNotices;
    pendingNotices = [];
    const rejected = pendingRejections;
    pendingRejections = [];
    const evicted = pendingEvictions;
    pendingEvictions = [];
    const settled = settledSincePublish;
    settledSincePublish = [];
    return Effect.forEach(signals, (signal) => Queue.offer(signal, undefined), {
      discard: true,
    }).pipe(
      Effect.andThen(Queue.offerAll(noticeQueue, notices)),
      Effect.andThen(PubSub.publishAll(rejectionHub, rejected)),
      Effect.andThen(PubSub.publishAll(scopeEvictionHub, evicted)),
      Effect.andThen(
        Effect.forEach(
          settled,
          ([deferred, settlement]) => Deferred.succeed(deferred, settlement),
          { discard: true },
        ),
      ),
    );
  });

  const transition = <A>(section: (now: number) => A): Effect.Effect<A> =>
    Effect.flatMap(Clock.currentTimeMillis, (now) => Effect.sync(() => section(now))).pipe(
      Effect.tap(() => flushSignals),
      Effect.uninterruptible,
    );

  const setStatus = (next: SyncStatus) => {
    if (
      next.hydrated === status.hydrated &&
      next.syncSeq === status.syncSeq &&
      next.connection === status.connection &&
      next.pendingMutations === status.pendingMutations &&
      sameHealth(next.outbox, status.outbox)
    ) {
      return;
    }
    status = next;
    registry.set(statusAtom, next);
  };

  const putBase = (record: SyncRecord, changed: Set<string>, seq: SyncSeq, force = false) => {
    const key = recordKey(record);
    const previous = base.get(key);
    if (previous !== undefined && previous.scope !== null) {
      removeFromIndex(baseByScope, previous.scope, key);
    }
    base.set(key, record);
    baseSeqs.set(key, seq);
    if (record.scope !== null) addToIndex(baseByScope, record.scope, key);
    dirty.deletes.delete(key);
    dirty.puts.set(key, force || dirty.puts.get(key) === true);
    changed.add(key);
  };

  const deleteBase = (key: string, changed: Set<string>, seq: SyncSeq, force = false) => {
    const previous = base.get(key);
    if (previous === undefined) return;
    if (previous.scope !== null) removeFromIndex(baseByScope, previous.scope, key);
    base.delete(key);
    baseSeqs.delete(key);
    dirty.puts.delete(key);
    const prevDel = dirty.deletes.get(key);
    dirty.deletes.set(key, {
      seq,
      force: force || prevDel?.force === true,
      scope: previous.scope,
    });
    changed.add(key);
  };

  const scopesHydratedSince = (seq: SyncSeq): ReadonlySet<ScopeId> => {
    const fresh = new Set<ScopeId>();
    for (const [scope, checkpoint] of hydratedScopes) {
      if (checkpoint.seq >= seq) fresh.add(scope);
    }
    return fresh;
  };

  const replaceBase = (
    records: ReadonlyArray<SyncRecord>,
    changed: Set<string>,
    seq: SyncSeq,
    allowRegression: boolean,
    now: number,
    keep: ReadonlySet<ScopeId> = new Set(),
  ) => {
    const keptRecords: Array<readonly [SyncRecord, SyncSeq]> = [];
    const keptCheckpoints: Array<readonly [ScopeId, ScopeCheckpoint]> = [];
    for (const scope of keep) {
      const checkpoint = hydratedScopes.get(scope);
      if (checkpoint === undefined) continue;
      keptCheckpoints.push([scope, checkpoint]);
      for (const key of baseByScope.get(scope) ?? []) {
        const record = base.get(key);
        if (record !== undefined && tierOf(record) === 1) {
          keptRecords.push([record, baseSeqs.get(key) ?? checkpoint.seq]);
        }
      }
    }
    const isKept = (record: SyncRecord) =>
      record.scope !== null && tierOf(record) === 1 && keep.has(record.scope);
    for (const key of base.keys()) changed.add(key);
    base.clear();
    baseSeqs.clear();
    baseByScope.clear();
    hydratedScopes.clear();
    memoryOnlyScopes.clear();
    pendingDeletes.clear();
    baseIncomplete = false;
    dirty.replaceAll = true;
    dirty.allowRegression = dirty.allowRegression || allowRegression;
    dirty.puts.clear();
    dirty.deletes.clear();
    for (const record of records) {
      if (isKept(record)) continue;
      putBase(record, changed, seq);
      if (record.scope !== null && tierOf(record) === 1) {
        hydratedScopes.set(record.scope, { seq, lastUsedAt: now });
      }
    }
    for (const [record, recordSeq] of keptRecords) putBase(record, changed, recordSeq);
    for (const [scope, checkpoint] of keptCheckpoints) hydratedScopes.set(scope, checkpoint);
  };

  const track = (mutationId: MutationId) => {
    tracked.add(mutationId);
  };

  const waiterFor = (
    mutationId: MutationId,
    candidate: Deferred.Deferred<MutationSettlement>,
  ): Deferred.Deferred<MutationSettlement> => {
    const known = settlementWaiters.get(mutationId);
    if (known !== undefined) return known;
    settlementWaiters.set(mutationId, candidate);
    return candidate;
  };

  const finish = (mutationId: MutationId, settlement: MutationSettlement): boolean => {
    if (phases.delete(mutationId)) phasesChanged = true;
    parked.delete(mutationId);
    if (!tracked.delete(mutationId)) return false;
    const waiter = settlementWaiters.get(mutationId);
    settlementWaiters.delete(mutationId);
    if (waiter !== undefined) settledSincePublish.push([waiter, settlement]);
    return true;
  };

  const publishRejection = (rejection: MutationRejection) => {
    if (rejectionListeners === 0) unheardRejections.push(rejection);
    else pendingRejections.push(rejection);
  };

  const rejections = Stream.unwrap(
    Effect.gen(function* () {
      const subscription = yield* PubSub.subscribe(rejectionHub);
      const unheard = yield* Effect.acquireRelease(
        Effect.sync(() => {
          rejectionListeners += 1;
          const taken = unheardRejections;
          unheardRejections = [];
          return taken;
        }),
        () =>
          Effect.sync(() => {
            rejectionListeners -= 1;
          }),
      );
      return Stream.concat(Stream.fromIterable(unheard), Stream.fromSubscription(subscription));
    }),
  );

  const findEntry = (mutationId: MutationId) =>
    entries.find((candidate) => idOf(candidate) === mutationId);

  const replaceLanding = (next: ReadonlyArray<LandingEntry>) => {
    landing = next;
    raisedSignals.add(landingSignal);
  };

  const land = (mutation: PendingMutation, appliedAtSeq: SyncSeq, landedAt: number) => {
    const mutationId = mutation.envelope.mutationId;
    replaceLanding(
      [
        ...landing.filter((entry) => entry.mutationId !== mutationId),
        landingOf(mutation, appliedAtSeq, landedAt),
      ].slice(-landingLimit),
    );
  };

  interface Conclusion {
    readonly entry: OutboxEntry;
    readonly settlement: MutationSettlement;
  }

  const conclude = (
    entry: OutboxEntry,
    settlement: MutationSettlement,
    changed: Set<string>,
    visibleSeq: SyncSeq,
    now: number,
  ): Conclusion => {
    for (const patch of entry.mutation.patches) changed.add(patchKey(patch));
    finish(idOf(entry), settlement);
    retired.add(idOf(entry));
    const appliedAtSeq =
      settlement._tag === "Applied" && entry.mutation.patches.length > 0
        ? settlement.syncSeq
        : null;
    const awaiting = appliedAtSeq !== null && appliedAtSeq > visibleSeq;
    entries = entries.flatMap((candidate) =>
      candidate !== entry
        ? [candidate]
        : awaiting
          ? [{ mutation: entry.mutation, appliedAtSeq }]
          : [],
    );
    if (appliedAtSeq !== null && !awaiting) {
      land(entry.mutation, appliedAtSeq, now);
    }
    return { entry, settlement };
  };

  const announceRejections = (
    concluded: ReadonlyArray<Conclusion>,
    rootOf: (mutationId: MutationId) => PendingMutation | undefined,
  ) => {
    const groups = new Map<
      MutationId,
      {
        readonly root: PendingMutation;
        readonly code: string;
        readonly message: string;
        readonly cascaded: Array<OutboxEntry>;
      }
    >();
    for (const { entry, settlement } of concluded) {
      const rejection = rejectionOf(settlement);
      if (rejection === undefined) continue;
      const mutationId = idOf(entry);
      const rootId = rejection.causedBy ?? mutationId;
      const root =
        concluded.find((candidate) => idOf(candidate.entry) === rootId)?.entry.mutation ??
        rootOf(rootId);
      if (root === undefined) continue;
      const group = groups.get(rootId) ?? {
        root,
        code: rejection.code,
        message: rejection.message,
        cascaded: [],
      };
      if (rootId !== mutationId) group.cascaded.push(entry);
      groups.set(rootId, group);
    }
    for (const [rootId, group] of groups) {
      if (announced.has(rootId)) continue;
      announced.add(rootId);
      const rejection: MutationRejection = {
        mutationId: rootId,
        kind: group.root.envelope.kind,
        patches: group.root.patches,
        code: group.code,
        message: group.message,
        cascaded: group.cascaded.map(asCascaded),
        observed: claims.has(rootId),
      };
      if (origins.has(rootId) || !siblings) publishRejection(rejection);
      else if (writer) {
        pendingNotices.push({ rejection, origin: group.root.envelope.clientId });
      }
    }
    for (const { entry } of concluded) claims.delete(idOf(entry));
  };

  const scopeEvictionHub = yield* PubSub.unbounded<ScopeId>();

  const visibleFor = (mutation: PendingMutation, globalSeq: SyncSeq): SyncSeq => {
    const scope = mutation.scope;
    if (scope === undefined || scope === null) return globalSeq;
    const scoped = hydratedScopes.get(scope)?.seq;
    return scoped === undefined ? globalSeq : maxSeq(globalSeq, scoped);
  };

  const adopt = (
    rows: ReadonlyArray<StoredOutboxEntry>,
    changed: Set<string>,
    visibleSeq: SyncSeq,
    now: number,
  ) => {
    const rowsById = new Map(rows.map((row) => [row.mutationId, row]));
    const concluded: Array<Conclusion> = [];
    for (const entry of entries) {
      if (entry.appliedAtSeq !== null) continue;
      const row = rowsById.get(idOf(entry));
      const settlement =
        row === undefined
          ? cancelled
          : row.state._tag === "Settled"
            ? row.state.settlement
            : undefined;
      if (settlement !== undefined)
        concluded.push(
          conclude(entry, settlement, changed, visibleFor(entry.mutation, visibleSeq), now),
        );
    }
    for (const known of [retired, announced, origins]) {
      for (const mutationId of known) {
        if (!rowsById.has(mutationId)) known.delete(mutationId);
      }
    }
    for (const mutationId of Array.from(unpersisted.keys())) {
      const row = rowsById.get(mutationId);
      if (row === undefined || !isOpen(row)) unpersisted.delete(mutationId);
    }
    const held = new Set(entries.map(idOf));
    const added: Array<OutboxEntry> = [];
    for (const row of rows) {
      const mutationId = row.mutationId;
      if (held.has(mutationId) || retired.has(mutationId)) continue;
      if (row.state._tag !== "Settled") {
        track(mutationId);
        for (const patch of row.mutation.patches) changed.add(patchKey(patch));
        added.push({ mutation: row.mutation, appliedAtSeq: null });
        continue;
      }
      const { settlement, at } = row.state;
      if (tracked.has(mutationId)) finish(mutationId, settlement);
      if (settlement._tag !== "Applied" || row.mutation.patches.length === 0) continue;
      if (settlement.syncSeq > visibleFor(row.mutation, visibleSeq)) {
        retired.add(mutationId);
        for (const patch of row.mutation.patches) changed.add(patchKey(patch));
        added.push({ mutation: row.mutation, appliedAtSeq: settlement.syncSeq });
      } else if (at + landingMillis > now) {
        retired.add(mutationId);
        land(row.mutation, settlement.syncSeq, at);
      }
    }
    if (added.length > 0) {
      const position = (entry: OutboxEntry) => rowsById.get(idOf(entry))?.order ?? -1;
      entries = [...entries, ...added].toSorted((a, b) => position(a) - position(b));
    }
    announceRejections(concluded, (mutationId) => rowsById.get(mutationId)?.mutation);
  };

  const learn = (
    mutationId: MutationId,
    settlement: MutationSettlement,
    changed: Set<string>,
    visibleSeq: SyncSeq,
    now: number,
  ): Conclusion | undefined => {
    unpersisted.set(mutationId, settlement);
    retired.add(mutationId);
    raisedSignals.add(reconcileSignal);
    const entry = findEntry(mutationId);
    if (entry === undefined || entry.appliedAtSeq !== null) return undefined;
    return conclude(entry, settlement, changed, visibleFor(entry.mutation, visibleSeq), now);
  };

  const touchesScope = (patch: OptimisticPatch, scope: ScopeId): boolean =>
    (patch._tag === "Upsert" && patch.scope === scope) ||
    (patch._tag === "Merge" && patch.scope === scope) ||
    base.get(patchKey(patch))?.scope === scope ||
    effective.get(patchKey(patch))?.scope === scope;

  const evictScopeEntries = (scope: ScopeId, changed: Set<string>, now: number) => {
    replaceLanding(
      landing.filter((landed) => !landed.patches.some((patch) => touchesScope(patch, scope))),
    );
    const unanswered = entries.filter((entry) => entry.appliedAtSeq === null);
    const doomed = unanswered.filter(
      (entry) =>
        entry.mutation.scope === scope ||
        entry.mutation.patches.some((patch) => touchesScope(patch, scope)),
    );
    const concluded: Array<Conclusion> = [];
    for (const root of doomed) {
      if (!entries.includes(root)) continue;
      const rootId = idOf(root);
      const dependents = dependentsOf(unanswered, root, (entry) => entry.mutation).filter((entry) =>
        entries.includes(entry),
      );
      const evicted = learn(rootId, { _tag: "Evicted", scope }, changed, status.syncSeq, now);
      if (evicted !== undefined) concluded.push(evicted);
      for (const dependent of dependents) {
        const withdrawn = learn(
          idOf(dependent),
          { _tag: "Rejected", ...evictedRejection, causedBy: rootId },
          changed,
          status.syncSeq,
          now,
        );
        if (withdrawn !== undefined) concluded.push(withdrawn);
      }
    }
    announceRejections(concluded, () => undefined);
  };

  const settleApplied = (seq: SyncSeq, changed: Set<string>, now: number) => {
    for (const entry of entries) {
      if (entry.appliedAtSeq === null || entry.appliedAtSeq > visibleFor(entry.mutation, seq)) {
        continue;
      }
      entries = entries.filter((candidate) => candidate !== entry);
      for (const patch of entry.mutation.patches) changed.add(patchKey(patch));
      land(entry.mutation, entry.appliedAtSeq, now);
    }
  };

  const writeDelta = (delta: SyncDelta, changed: Set<string>, force: boolean) => {
    const key = recordKey(delta);
    if (newerThan(key, delta.scope, delta.seq)) return;
    if (delta.op === "delete") {
      deleteBase(key, changed, delta.seq, force);
      if (
        !force &&
        delta.scope !== null &&
        (hydratedScopes.get(delta.scope)?.seq ?? syncSeqZero) < delta.seq
      ) {
        const deletes = pendingDeletes.get(delta.scope) ?? new Map<string, SyncSeq>();
        deletes.set(key, delta.seq);
        pendingDeletes.set(delta.scope, deletes);
      }
    } else {
      const record: SyncRecord = {
        entity: delta.entity,
        id: delta.id,
        scope: delta.scope,
        value: delta.value,
        updatedAt: delta.at,
      };
      if (
        !force &&
        delta.scope !== null &&
        tierOf(record) === 1 &&
        (hydratedScopes.get(delta.scope)?.seq ?? syncSeqZero) >= delta.seq
      )
        return;
      putBase(record, changed, delta.seq, force);
    }
  };

  const applyDelta = (
    delta: SyncDelta,
    seq: SyncSeq,
    changed: Set<string>,
    now: number,
  ): SyncSeq => {
    const revokedSeq = delta.scope === null ? undefined : revokedScopes.get(delta.scope);
    if (revokedSeq !== undefined && delta.seq <= revokedSeq) {
      if (delta.ackMutationId !== null) {
        learn(
          delta.ackMutationId,
          { _tag: "Applied", syncSeq: delta.seq },
          changed,
          maxSeq(seq, delta.seq),
          now,
        );
      }
      return maxSeq(seq, delta.seq);
    }
    let next = seq;
    if (delta.seq > seq) {
      const checkpoint = delta.scope === null ? undefined : hydratedScopes.get(delta.scope);
      writeDelta(delta, changed, false);
      if (delta.scope !== null && checkpoint !== undefined && delta.seq === checkpoint.seq + 1) {
        coverScope(delta.scope, delta.seq, now);
      }
      next = delta.seq;
    }
    if (delta.ackMutationId !== null) {
      learn(
        delta.ackMutationId,
        { _tag: "Applied", syncSeq: delta.seq },
        changed,
        maxSeq(next, delta.seq),
        now,
      );
    }
    return next;
  };

  const applyScopedDelta = (
    delta: SyncDelta,
    knownSeq: SyncSeq,
    changed: Set<string>,
    now: number,
  ) => {
    if (delta.seq > knownSeq) writeDelta(delta, changed, true);
    if (delta.ackMutationId !== null) {
      learn(
        delta.ackMutationId,
        { _tag: "Applied", syncSeq: delta.seq },
        changed,
        maxSeq(knownSeq, delta.seq),
        now,
      );
    }
  };

  const applyPacketState = (packet: SyncPacket, changed: Set<string>, now: number): SyncSeq => {
    const seq = status.syncSeq;
    switch (packet._tag) {
      case "Bootstrap": {
        if (packet.snapshot.syncSeq < seq) return seq;
        for (const [scope, revokedSeq] of revokedScopes) {
          if (revokedSeq <= packet.snapshot.syncSeq) revokedScopes.delete(scope);
        }
        const filtered = packet.snapshot.records.filter((record) => {
          if (record.scope === null) return true;
          const revokedSeq = revokedScopes.get(record.scope);
          return revokedSeq === undefined || packet.snapshot.syncSeq > revokedSeq;
        });
        replaceBase(
          filtered,
          changed,
          packet.snapshot.syncSeq,
          false,
          now,
          scopesHydratedSince(packet.snapshot.syncSeq),
        );
        return packet.snapshot.syncSeq;
      }
      case "Reset": {
        revokedScopes.clear();
        replaceBase(packet.snapshot.records, changed, packet.snapshot.syncSeq, true, now);
        return packet.snapshot.syncSeq;
      }
      case "DeltaBatch": {
        let next = seq;
        for (const delta of packet.deltas) next = applyDelta(delta, next, changed, now);
        return maxSeq(next, packet.syncSeq);
      }
      case "Delta":
        return applyDelta(packet.delta, seq, changed, now);
      case "ScopeHydrate": {
        const revokedSeq = revokedScopes.get(packet.scope);
        if (revokedSeq !== undefined && packet.syncSeq <= revokedSeq) return seq;
        const knownSeq = hydratedScopes.get(packet.scope)?.seq ?? syncSeqZero;
        if (packet.syncSeq < knownSeq) return seq;
        if (revokedSeq !== undefined) revokedScopes.delete(packet.scope);
        const incoming = new Set(packet.records.map(recordKey));
        for (const key of Array.from(baseByScope.get(packet.scope) ?? [])) {
          const existing = base.get(key);
          if (
            !incoming.has(key) &&
            existing !== undefined &&
            tierOf(existing) === 1 &&
            !newerThan(key, packet.scope, packet.syncSeq)
          ) {
            deleteBase(key, changed, packet.syncSeq, true);
          }
        }
        for (const record of packet.records) {
          if (!newerThan(recordKey(record), record.scope, packet.syncSeq))
            putBase(record, changed, packet.syncSeq, true);
        }
        memoryOnlyScopes.delete(packet.scope);
        coverScope(packet.scope, packet.syncSeq, now);
        return seq;
      }
      case "ScopeDeltas": {
        const revokedSeq = revokedScopes.get(packet.scope);
        if (revokedSeq !== undefined && packet.syncSeq <= revokedSeq) return seq;
        const existingCheckpoint = hydratedScopes.get(packet.scope);
        if (existingCheckpoint === undefined) return seq;
        const knownSeq = existingCheckpoint.seq;
        if (packet.sinceSeq !== undefined && packet.sinceSeq > knownSeq) return seq;
        if (packet.syncSeq < knownSeq) return seq;
        const minSeq = revokedSeq === undefined ? knownSeq : maxSeq(knownSeq, revokedSeq);
        for (const delta of packet.deltas) applyScopedDelta(delta, minSeq, changed, now);
        if (revokedSeq !== undefined) revokedScopes.delete(packet.scope);
        coverScope(packet.scope, packet.syncSeq, now);
        return seq;
      }
      case "ScopeEvict": {
        if (packet.syncSeq < seq) return seq;
        const nextSeq = maxSeq(seq, packet.syncSeq);
        const prevRevoked = revokedScopes.get(packet.scope);
        revokedScopes.set(
          packet.scope,
          prevRevoked === undefined ? packet.syncSeq : maxSeq(prevRevoked, packet.syncSeq),
        );
        evictScopeEntries(packet.scope, changed, now);
        for (const key of Array.from(baseByScope.get(packet.scope) ?? [])) {
          deleteBase(key, changed, nextSeq, true);
        }
        hydratedScopes.delete(packet.scope);
        memoryOnlyScopes.delete(packet.scope);
        pendingDeletes.delete(packet.scope);
        pendingEvictions.push(packet.scope);
        return nextSeq;
      }
    }
  };

  const wake = yield* Queue.sliding<void>(1);
  const flushLock = yield* Semaphore.make(1);

  const markChanged = () => {
    dirty.meta = true;
    raisedSignals.add(wake);
  };

  const canonicalDirty = () =>
    dirty.replaceAll || dirty.puts.size > 0 || dirty.deletes.size > 0 || dirty.meta;

  const snapshotHydratedScopes = (): HydratedScopesMap => {
    const out: Record<string, ScopeCheckpoint> = {};
    for (const [scope, checkpoint] of hydratedScopes) {
      if (!memoryOnlyScopes.has(scope) && !pendingDeletes.has(scope)) out[scope] = checkpoint;
    }
    return out;
  };

  const takeCommit = (): PendingCommit | null => {
    if (!open) return null;
    const canonical = writer && canonicalDirty();
    if (!writer && canonicalDirty()) {
      if (baseIncomplete) coverageGap = true;
      dirty.replaceAll = !baseIncomplete;
      dirty.puts.clear();
      dirty.deletes.clear();
    }
    if (!canonical) return null;
    const replaceAll = dirty.replaceAll;
    const allowRegression = dirty.allowRegression;
    const puts = Array.from(dirty.puts.entries());
    const deletes = Array.from(dirty.deletes.entries());
    const putItems: ReadonlyArray<readonly [string, boolean]> = replaceAll
      ? Array.from(base.keys(), (key) => [key, false] as const)
      : puts;
    const scopesSnapshot = snapshotHydratedScopes();
    const request: CommitRequest = {
      replaceAll,
      ...(allowRegression ? { allowRegression: true } : {}),
      incomplete: baseIncomplete,
      puts: putItems.flatMap(([key, force]) => {
        const record = base.get(key);
        if (record === undefined) return [];
        const seq = baseSeqs.get(key);
        return [
          {
            record,
            tier: tierOf(record),
            ...(seq === undefined ? {} : { seq }),
            ...(force ? { force: true } : {}),
          },
        ];
      }),
      deletes: replaceAll
        ? []
        : deletes.map(([key, info]) => ({
            key,
            seq: info.seq,
            scope: info.scope,
            ...(info.force ? { force: true } : {}),
          })),
      meta: {
        syncSeq: status.syncSeq,
        schemaVersion: storage.namespace.schemaVersion,
        ...(options.bootstrapGeneration === undefined
          ? {}
          : { bootstrapGeneration: options.bootstrapGeneration }),
        hydratedScopes: scopesSnapshot,
      },
    };
    dirty.replaceAll = false;
    dirty.allowRegression = false;
    dirty.puts.clear();
    dirty.deletes.clear();
    dirty.meta = false;
    return { request, replaceAll, allowRegression, puts, deletes };
  };

  const restore = (pending: PendingCommit) => {
    dirty.replaceAll = dirty.replaceAll || pending.replaceAll;
    dirty.allowRegression = dirty.allowRegression || pending.allowRegression;
    dirty.meta = true;
    for (const [key, force] of pending.puts) {
      if (!dirty.deletes.has(key)) dirty.puts.set(key, force || dirty.puts.get(key) === true);
    }
    for (const [key, info] of pending.deletes) {
      const known = dirty.deletes.get(key);
      if (dirty.puts.has(key) || (known !== undefined && known.seq >= info.seq)) continue;
      dirty.deletes.set(key, {
        seq: info.seq,
        force: info.force || known?.force === true,
        scope: info.scope,
      });
    }
  };

  let failedCommits = 0;

  const noteEvictions = (result: CommitResult) => {
    if (result.budgetIncomplete) baseIncomplete = true;
    for (const scope of result.evictedScopes) {
      if (hydratedScopes.has(scope)) memoryOnlyScopes.add(scope);
    }
  };

  const commitDirty = Effect.suspend(() => {
    const pending = takeCommit();
    if (pending === null) return Effect.void;
    return storage.commit(pending.request).pipe(
      Effect.tap((result) =>
        Effect.sync(() => {
          failedCommits = 0;
          noteEvictions(result);
          if (pending.replaceAll) coverageGap = false;
          if (!coverageGap && pending.request.meta !== undefined) {
            caughtUpSeq = maxSeq(caughtUpSeq, pending.request.meta.syncSeq);
          }
        }),
      ),
      Effect.asVoid,
      Effect.catch((error) =>
        Effect.sync(() => {
          restore(pending);
          failedCommits += 1;
        }).pipe(
          Effect.andThen(Queue.offer(wake, undefined)),
          Effect.andThen(Effect.logWarning("Sync cache write failed; it will be retried", error)),
        ),
      ),
    );
  });

  const commitCache = flushLock.withPermits(1)(commitDirty);

  const persistMillis = Duration.toMillis(persistDelay);
  const retryDelay = () =>
    Duration.millis(
      failedCommits === 0
        ? persistMillis
        : Math.min(persistMillis * 2 ** failedCommits, maxPersistRetryMillis),
    );

  yield* Effect.forkScoped(
    Effect.forever(
      Queue.take(wake).pipe(
        Effect.andThen(Effect.suspend(() => Effect.sleep(retryDelay()))),
        Effect.andThen(commitCache),
      ),
    ),
  );
  yield* Effect.addFinalizer(() =>
    flush.pipe(
      Effect.andThen(
        transition(() => {
          for (const mutationId of Array.from(tracked)) finish(mutationId, cancelled);
        }),
      ),
    ),
  );

  const apply = (packet: SyncPacket) =>
    transition((now) => {
      if (!open) return;
      const changed = new Set<string>();
      const syncSeq = applyPacketState(packet, changed, now);
      settleApplied(syncSeq, changed, now);
      if (packet._tag === "ScopeHydrate" || packet._tag === "ScopeDeltas") {
        settleApplied(packet.syncSeq, changed, now);
      }
      publish(now, changed, { syncSeq });
      markChanged();
    });

  const hydrate = Effect.fn("SyncStore.hydrate")(function* () {
    const snapshot = yield* storage.loadSnapshot;
    return yield* transition((now) => {
      const changed = new Set<string>(base.keys());
      open = true;
      hydratedScopes.clear();
      memoryOnlyScopes.clear();
      pendingDeletes.clear();
      revokedScopes.clear();
      base.clear();
      baseSeqs.clear();
      baseByScope.clear();
      const versionMismatch =
        Option.isSome(snapshot.meta) &&
        snapshot.meta.value.schemaVersion !== storage.namespace.schemaVersion;
      const usable = Option.filter(
        snapshot.meta,
        (meta) => meta.schemaVersion === storage.namespace.schemaVersion,
      );
      if (!versionMismatch) {
        for (const stored of snapshot.records) {
          const record = toSyncRecord(stored);
          const key = recordKey(record);
          base.set(key, record);
          if (stored.seq !== undefined) baseSeqs.set(key, stored.seq);
          if (record.scope !== null) addToIndex(baseByScope, record.scope, key);
          changed.add(key);
        }
      }
      baseIncomplete = Option.match(usable, {
        onNone: () => !versionMismatch && snapshot.records.length > 0,
        onSome: (meta) => meta.incomplete || staleGeneration(options.bootstrapGeneration, meta),
      });
      const hydratedSeq = Option.match(usable, {
        onNone: () => syncSeqZero,
        onSome: (meta) =>
          meta.incomplete || staleGeneration(options.bootstrapGeneration, meta)
            ? syncSeqZero
            : meta.syncSeq,
      });
      if (
        Option.isSome(usable) &&
        !staleGeneration(options.bootstrapGeneration, usable.value) &&
        usable.value.hydratedScopes !== undefined
      ) {
        for (const [rawScope, checkpoint] of Object.entries(usable.value.hydratedScopes)) {
          const decoded = decodeScopeOption(rawScope);
          if (Option.isSome(decoded)) hydratedScopes.set(decoded.value, checkpoint);
        }
      }
      for (const entry of entries) {
        for (const patch of entry.mutation.patches) changed.add(patchKey(patch));
      }
      caughtUpSeq = hydratedSeq;
      coverageGap = false;
      adopt(snapshot.outbox, changed, hydratedSeq, now);
      publish(now, changed, { hydrated: true, syncSeq: hydratedSeq });
      return status;
    });
  });

  const outboxRequest = (ops: ReadonlyArray<OutboxOp>, now: number): OutboxRequest =>
    writer
      ? {
          ops: [
            ...Array.from(unpersisted, ([mutationId, settlement]): OutboxOp => ({
              _tag: "Settle",
              mutationId,
              settlement,
            })),
            ...ops,
          ],
          coalesce: true,
          expireBefore: now - landingMillis,
          caughtUpSeq,
        }
      : { ops };

  const adoptState = (state: OutboxState) =>
    transition((now): ReadonlyArray<SettledRow> => {
      const changed = new Set<string>();
      adopt(state.rows, changed, status.syncSeq, now);
      publish(now, changed);
      return state.settled;
    });

  const writeOutbox = (ops: ReadonlyArray<OutboxOp>) =>
    Effect.flatMap(Clock.currentTimeMillis, (now) =>
      open
        ? storage.commit({ outbox: outboxRequest(ops, now) }).pipe(
            Effect.flatMap((result) => {
              noteEvictions(result);
              return adoptState(result.outbox);
            }),
          )
        : Effect.succeed<ReadonlyArray<SettledRow>>([]),
    );

  const enqueue = Effect.fn("SyncStore.enqueue")(function* (mutation: PendingMutation) {
    return yield* outboxLock.withPermits(1)(
      Effect.uninterruptible(
        Effect.gen(function* () {
          const mutationId = mutation.envelope.mutationId;
          const waiter = yield* Deferred.make<MutationSettlement>();
          const now = yield* Clock.currentTimeMillis;
          if (!open) {
            return { settled: settledAs(cancelled) } satisfies EnqueueResult;
          }
          track(mutationId);
          const settled = Deferred.await(waiterFor(mutationId, waiter));
          const provisional: OutboxEntry = { mutation, appliedAtSeq: null };
          const shown = mutation.patches.map(patchKey);
          origins.add(mutationId);
          if (findEntry(mutationId) === undefined) {
            entries = [...entries, provisional];
            publish(now, shown);
          }
          yield* flushSignals;
          yield* writeOutbox([{ _tag: "Put", mutation }]).pipe(
            Effect.tapError(() =>
              transition((failedAt) => {
                origins.delete(mutationId);
                if (!entries.includes(provisional)) return;
                entries = entries.filter((entry) => entry !== provisional);
                finish(mutationId, cancelled);
                publish(failedAt, shown);
              }),
            ),
          );
          return { settled } satisfies EnqueueResult;
        }),
      ),
    );
  });

  const reconcile = outboxLock.withPermits(1)(
    Effect.suspend(() =>
      writer
        ? writeOutbox([])
        : Effect.flatMap(storage.readOutbox, (rows) =>
            open
              ? adoptState({ rows, settled: [] })
              : Effect.succeed<ReadonlyArray<SettledRow>>([]),
          ),
    ),
  );

  const markSent = (mutationIds: ReadonlyArray<MutationId>) =>
    outboxLock.withPermits(1)(
      writeOutbox(mutationIds.map((mutationId): OutboxOp => ({ _tag: "Send", mutationId }))).pipe(
        Effect.map(() =>
          mutationIds.filter((mutationId) => findEntry(mutationId)?.appliedAtSeq === null),
        ),
      ),
    );

  const settle = (mutationId: MutationId, settlement: MutationSettlement) =>
    outboxLock.withPermits(1)(writeOutbox([{ _tag: "Settle", mutationId, settlement }]));

  const persistOutbox = Effect.suspend(() =>
    writer ? outboxLock.withPermits(1)(writeOutbox([])) : Effect.void,
  ).pipe(
    Effect.asVoid,
    Effect.catch((error) => Effect.logWarning("Learned outcomes could not be stored yet", error)),
  );

  const flush = commitCache.pipe(Effect.andThen(persistOutbox));

  const claimReady = outboxLock.withPermits(1)(
    Effect.sync(() => {
      const unanswered = entries.filter((entry) => entry.appliedAtSeq === null);
      const claimed: Array<OutboxEntry> = [];
      for (const [index, candidate] of unanswered.entries()) {
        const mutationId = candidate.mutation.envelope.mutationId;
        if (inFlight.has(mutationId) || parked.has(mutationId)) continue;
        const blocked = unanswered
          .slice(0, index)
          .some((earlier) => blocks(earlier.mutation, candidate.mutation));
        if (blocked) continue;
        inFlight.add(mutationId);
        claimed.push(candidate);
      }
      return claimed;
    }),
  );

  const release = (mutationId: MutationId) =>
    Effect.sync(() => {
      inFlight.delete(mutationId);
    }).pipe(Effect.andThen(Queue.offer(outboxSignal, undefined)), Effect.asVoid);

  const park = (mutationId: MutationId) =>
    Effect.sync(() => {
      if (tracked.has(mutationId)) parked.add(mutationId);
    });

  const unpark = Effect.sync(() => parked.clear());

  const claim = (mutationId: MutationId) =>
    Effect.sync(() => {
      if (tracked.has(mutationId)) claims.add(mutationId);
    });

  const setPhase = (mutationId: MutationId, phase: DispatchPhase) =>
    transition((now) => {
      if (!tracked.has(mutationId) || phases.get(mutationId) === phase) return;
      phases.set(mutationId, phase);
      phasesChanged = true;
      publish(now, []);
    });

  const setConnection = (connection: ConnectionState) =>
    transition((now) => Atom.batch(() => publish(now, [], { connection })));

  const awaitSettled = (mutationId: MutationId) =>
    Effect.flatMap(Deferred.make<MutationSettlement>(), (candidate) =>
      Effect.suspend(() =>
        tracked.has(mutationId) ? Deferred.await(waiterFor(mutationId, candidate)) : Effect.void,
      ),
    ).pipe(Effect.asVoid);

  const refreshHealth = transition((now) =>
    Atom.batch(() => setStatus({ ...status, outbox: healthOf(status.connection, now) })),
  );

  const watchHealth = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const oldest = oldestUnanswered();
    const wait =
      oldest === null || now >= oldest + slowMillis
        ? Queue.take(healthChanged)
        : Effect.raceFirst(
            Queue.take(healthChanged),
            Effect.sleep(Duration.millis(oldest + slowMillis - now)),
          );
    yield* wait;
    yield* refreshHealth;
  });

  yield* Effect.forkScoped(Effect.forever(watchHealth));

  const pruneLanding = transition((now) => {
    const kept = landing.filter((entry) => entry.landedAt + landingMillis > now);
    if (kept.length === landing.length) return;
    replaceLanding(kept);
    raisedSignals.add(reconcileSignal);
    Atom.batch(refreshOutboxView);
  });

  const watchLanding = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const oldest = landing.reduce<LandingEntry | undefined>(
      (earliest, entry) =>
        earliest === undefined || entry.landedAt < earliest.landedAt ? entry : earliest,
      undefined,
    );
    yield* oldest === undefined
      ? Queue.take(landingSignal)
      : Effect.raceFirst(
          Queue.take(landingSignal),
          Effect.sleep(Duration.millis(Math.max(0, oldest.landedAt + landingMillis - now))),
        );
    yield* pruneLanding;
  });

  yield* Effect.forkScoped(Effect.forever(watchLanding));

  const setCanonicalWriter = (next: boolean) =>
    transition(() => {
      if (writer === next) return;
      writer = next;
      if (next) markChanged();
    });

  const touchScope = (scope: ScopeId) =>
    transition((now) => {
      const existing = hydratedScopes.get(scope);
      if (existing === undefined) return;
      hydratedScopes.set(scope, { ...existing, lastUsedAt: now });
      markChanged();
    });

  const reset = transition((now) => {
    open = false;
    baseIncomplete = false;
    hydratedScopes.clear();
    memoryOnlyScopes.clear();
    pendingDeletes.clear();
    revokedScopes.clear();
    inFlight.clear();
    parked.clear();
    const changed = new Set<string>([...base.keys(), ...effective.keys()]);
    base.clear();
    baseSeqs.clear();
    baseByScope.clear();
    entries = [];
    landing = [];
    for (const mutationId of Array.from(tracked)) finish(mutationId, cancelled);
    claims.clear();
    origins.clear();
    retired.clear();
    announced.clear();
    unpersisted.clear();
    unheardRejections = [];
    dirty.replaceAll = false;
    dirty.allowRegression = false;
    dirty.puts.clear();
    dirty.deletes.clear();
    dirty.meta = false;
    publish(now, changed, { hydrated: false, syncSeq: syncSeqZero });
  });

  return SyncStore.of({
    entityAtom: (entity, id) => entityFamily(recordKey({ entity, id })),
    collectionAtom: (entity, scope) => collectionFamily(collectionKey(entity, scope)),
    statusAtom,
    outboxAtom,
    scopeOf: (entity, id) => {
      const key = recordKey({ entity, id });
      return (effective.get(key) ?? base.get(key))?.scope;
    },
    hydrate: hydrate(),
    apply,
    status: Effect.sync(() => status),
    resumeSeq: Effect.sync(() => (baseIncomplete ? syncSeqZero : status.syncSeq)),
    scopeSeq: (scope) =>
      Effect.sync(() =>
        memoryOnlyScopes.has(scope) ? syncSeqZero : (hydratedScopes.get(scope)?.seq ?? syncSeqZero),
      ),
    scopeHydrated: scopeHydratedFamily,
    touchScope,
    entries: Effect.sync(() => entries),
    claimReady,
    release,
    park,
    unpark,
    outboxChanged: Queue.take(outboxSignal),
    enqueue,
    reconcile,
    reconcileDue: Queue.take(reconcileSignal),
    reconcileInterval,
    markSent,
    settle,
    claim,
    notices: Queue.take(noticeQueue),
    publishRejection: (rejection) => transition(() => publishRejection(rejection)),
    setPhase,
    setConnection,
    awaitSettled,
    unsettled: (mutationId) => Effect.sync(() => tracked.has(mutationId)),
    setCanonicalWriter,
    scopeEvictions: Stream.fromPubSub(scopeEvictionHub),
    setSiblings: (next) =>
      Effect.sync(() => {
        siblings = next;
      }),
    rejections,
    flush,
    reset,
  });
});

export const layer = (
  options: SyncStoreOptions = {},
): Layer.Layer<SyncStore, never, SyncStorage | AtomRegistry.AtomRegistry> =>
  Layer.effect(SyncStore, makeSyncStore(options));

export class SyncStore extends Context.Service<SyncStore, Interface>()("refect/client/SyncStore") {
  static readonly layer = layer;
  static readonly make = makeSyncStore;
}
