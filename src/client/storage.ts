import { Clock, Context, Effect, Layer, Option, Schema } from "effect";
import {
  defaultClientMetadataBudget,
  resolveTier1GroupLimit,
  selectLruEvictions,
  type ClientMetadataBudget,
} from "../budget";
import {
  SyncSeq,
  type MutationId,
  type ScopeId,
  type SyncRecord,
  type SyncScope,
} from "../protocol";
import {
  StoredOutboxEntry,
  SyncStorageError,
  metaBytes,
  mutationBytes,
  recordKey,
  storedRecordBytes,
  type HydratedScopesMap,
  type RecordTier,
  type ScopeCheckpoint,
  type StorageNamespace,
  type StoredRecord,
  type SyncCheckpoint,
  type SyncMeta,
} from "./model";
import {
  byOrder,
  isReadable,
  planOutbox,
  type OutboxRequest,
  type SettledRow,
} from "./outbox-plan";

export interface RecordWrite {
  readonly record: SyncRecord;
  readonly tier: RecordTier;
  readonly seq?: SyncSeq;
  readonly force?: boolean;
}

export interface DeleteWrite {
  readonly key: string;
  readonly seq: SyncSeq;
  readonly force?: boolean;
  readonly scope?: SyncScope;
}

export interface CommitRequest {
  readonly replaceAll?: boolean;
  readonly allowRegression?: boolean;
  readonly incomplete?: boolean;
  readonly puts?: ReadonlyArray<RecordWrite>;
  readonly deletes?: ReadonlyArray<DeleteWrite>;
  readonly meta?: SyncCheckpoint;
  readonly outbox?: OutboxRequest;
}

export interface OutboxState {
  readonly rows: ReadonlyArray<StoredOutboxEntry>;
  readonly settled: ReadonlyArray<SettledRow>;
}

export interface CommitResult {
  readonly evicted: ReadonlyArray<string>;
  readonly evictedScopes: ReadonlyArray<ScopeId>;
  readonly rejected: ReadonlyArray<string>;
  readonly incomplete: boolean;
  readonly budgetIncomplete: boolean;
  readonly usedBytes: number;
  readonly outbox: OutboxState;
}

export interface StorageUsage {
  readonly bytes: number;
  readonly records: number;
  readonly tier1Groups: number;
}

export interface StorageSnapshot {
  readonly records: ReadonlyArray<StoredRecord>;
  readonly meta: Option.Option<SyncMeta>;
  readonly outbox: ReadonlyArray<StoredOutboxEntry>;
}

export interface IndexEntry {
  readonly key: string;
  readonly scope: SyncScope;
  readonly tier: RecordTier;
  readonly bytes: number;
  readonly lastUsedAt: number;
  readonly seq?: SyncSeq;
}

export interface DriverState {
  readonly index: ReadonlyArray<IndexEntry>;
  readonly meta: SyncMeta | undefined;
  readonly outbox: ReadonlyArray<StoredOutboxEntry>;
}

export interface DriverSnapshot {
  readonly records: ReadonlyArray<StoredRecord>;
  readonly meta: SyncMeta | undefined;
  readonly outbox: ReadonlyArray<StoredOutboxEntry>;
}

export interface DriverWrite {
  readonly clearRecords: boolean;
  readonly puts: ReadonlyArray<StoredRecord>;
  readonly deletes: ReadonlyArray<string>;
  readonly meta?: SyncMeta;
  readonly outboxPuts: ReadonlyArray<StoredOutboxEntry>;
  readonly outboxDeletes: ReadonlyArray<MutationId>;
}

export interface StorageDriver {
  readonly readSnapshot: Effect.Effect<DriverSnapshot, SyncStorageError>;
  readonly readOutbox: Effect.Effect<ReadonlyArray<StoredOutboxEntry>, SyncStorageError>;
  readonly readState: Effect.Effect<DriverState, SyncStorageError>;
  readonly transact: <A>(
    plan: (state: DriverState) => readonly [DriverWrite, A],
  ) => Effect.Effect<A, SyncStorageError>;
  readonly wipeUser: Effect.Effect<void, SyncStorageError>;
}

export interface Interface {
  readonly namespace: StorageNamespace;
  readonly budget: ClientMetadataBudget;
  readonly loadSnapshot: Effect.Effect<StorageSnapshot, SyncStorageError>;
  readonly readOutbox: Effect.Effect<ReadonlyArray<StoredOutboxEntry>, SyncStorageError>;
  readonly commit: (request: CommitRequest) => Effect.Effect<CommitResult, SyncStorageError>;
  readonly wipeUser: Effect.Effect<void, SyncStorageError>;
  readonly stats: Effect.Effect<StorageUsage, SyncStorageError>;
}

export class SyncStorage extends Context.Service<SyncStorage, Interface>()(
  "refect/client/SyncStorage",
) {}

export const defaultStoragePrefix = "refect";

export const namespaceUserPrefix = (
  namespace: Omit<StorageNamespace, "schemaVersion">,
  storagePrefix: string = defaultStoragePrefix,
): string =>
  `${storagePrefix}:${encodeURIComponent(namespace.appNamespace)}:${encodeURIComponent(namespace.userId)}:`;

export const namespaceName = (
  namespace: StorageNamespace,
  storagePrefix: string = defaultStoragePrefix,
): string => `${namespaceUserPrefix(namespace, storagePrefix)}v${namespace.schemaVersion}`;

const tier1Group = (entry: IndexEntry): string => entry.scope ?? "";

const scopeRecency = (
  scope: string,
  members: ReadonlyArray<IndexEntry>,
  hydratedScopes: Readonly<Record<string, ScopeCheckpoint>>,
): number => {
  let latest = hydratedScopes[scope]?.lastUsedAt ?? 0;
  for (const member of members) {
    if (member.lastUsedAt > latest) latest = member.lastUsedAt;
  }
  return latest;
};

const byRecency = (a: IndexEntry, b: IndexEntry) =>
  b.lastUsedAt - a.lastUsedAt || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0);

const enforceGroupLimits = (
  entries: Map<string, IndexEntry>,
  hydratedScopes: Readonly<Record<string, ScopeCheckpoint>>,
  budget: ClientMetadataBudget,
): { readonly evicted: ReadonlyArray<string>; readonly evictedScopes: ReadonlyArray<ScopeId> } => {
  const groups = new Map<
    string,
    { readonly scope: SyncScope; readonly members: Array<IndexEntry> }
  >();
  for (const entry of entries.values()) {
    if (entry.tier !== 1) continue;
    const groupKey = tier1Group(entry);
    const bucket = groups.get(groupKey) ?? { scope: entry.scope, members: [] };
    bucket.members.push(entry);
    groups.set(groupKey, bucket);
  }
  const evicted: Array<string> = [];
  const survivors: Array<{
    readonly scope: SyncScope;
    readonly recency: number;
    readonly members: Array<IndexEntry>;
  }> = [];
  const evictedScopes = new Set<ScopeId>();
  for (const [groupKey, bucket] of groups.entries()) {
    const limit = resolveTier1GroupLimit(budget, groupKey);
    const ordered = bucket.members.toSorted(byRecency);
    const cap = Number.isFinite(limit) ? Math.max(0, Math.floor(limit)) : ordered.length;
    if (ordered.length > cap && bucket.scope !== null) evictedScopes.add(bucket.scope);
    for (const extra of ordered.slice(cap)) evicted.push(extra.key);
    const kept = ordered.slice(0, cap);
    if (kept.length > 0) {
      survivors.push({
        scope: bucket.scope,
        recency: scopeRecency(groupKey, kept, hydratedScopes),
        members: kept,
      });
    }
  }
  survivors.sort((a, b) => b.recency - a.recency);
  for (const group of survivors.slice(budget.maxTier1Groups)) {
    for (const member of group.members) evicted.push(member.key);
    if (group.scope !== null) evictedScopes.add(group.scope);
  }
  return { evicted, evictedScopes: Array.from(evictedScopes) };
};

const totalBytes = (entries: Iterable<IndexEntry>) => {
  let sum = 0;
  for (const entry of entries) sum += entry.bytes;
  return sum;
};

const enforceByteCap = (
  entries: Map<string, IndexEntry>,
  hydratedScopes: Readonly<Record<string, ScopeCheckpoint>>,
  capBytes: number,
): {
  readonly evicted: ReadonlyArray<string>;
  readonly evictedScopes: ReadonlyArray<ScopeId>;
  readonly pinnedEvicted: boolean;
} => {
  if (totalBytes(entries.values()) <= capBytes) {
    return { evicted: [], evictedScopes: [], pinnedEvicted: false };
  }

  const evicted: Array<string> = [];
  const evictedScopes = new Set<ScopeId>();

  const tier1ByScope = new Map<
    string,
    { readonly scope: SyncScope; readonly members: Array<IndexEntry> }
  >();
  let tier0Bytes = 0;
  for (const entry of entries.values()) {
    if (entry.tier === 0) {
      tier0Bytes += entry.bytes;
      continue;
    }
    const groupKey = tier1Group(entry);
    const bucket = tier1ByScope.get(groupKey) ?? { scope: entry.scope, members: [] };
    bucket.members.push(entry);
    tier1ByScope.set(groupKey, bucket);
  }

  if (tier1ByScope.size > 0) {
    const scopeItems = Array.from(tier1ByScope.entries(), ([groupKey, bucket]) => ({
      key: groupKey,
      bytes: totalBytes(bucket.members),
      lastUsedAt: scopeRecency(groupKey, bucket.members, hydratedScopes),
      pinned: false,
    }));
    const tier1Cap = Math.max(0, capBytes - tier0Bytes);
    const chosenGroups = selectLruEvictions(scopeItems, 0, tier1Cap);
    for (const groupKey of chosenGroups) {
      const bucket = tier1ByScope.get(groupKey);
      if (bucket === undefined) continue;
      for (const member of bucket.members) {
        entries.delete(member.key);
        evicted.push(member.key);
      }
      if (bucket.scope !== null) evictedScopes.add(bucket.scope);
    }
  }

  if (totalBytes(entries.values()) <= capBytes) {
    return { evicted, evictedScopes: Array.from(evictedScopes), pinnedEvicted: false };
  }

  const tier0 = selectLruEvictions(
    Array.from(entries.values(), (entry) => ({
      key: entry.key,
      bytes: entry.bytes,
      lastUsedAt: entry.lastUsedAt,
      pinned: false,
    })),
    0,
    capBytes,
  );
  for (const key of tier0) {
    entries.delete(key);
    evicted.push(key);
  }
  return {
    evicted,
    evictedScopes: Array.from(evictedScopes),
    pinnedEvicted: tier0.length > 0,
  };
};

export type BudgetPlan =
  | { readonly _tag: "Exceeded"; readonly bytes: number }
  | { readonly _tag: "Planned"; readonly write: DriverWrite; readonly result: CommitResult };

const outboxTotal = (entries: Iterable<StoredOutboxEntry>) => {
  let sum = 0;
  for (const entry of entries) sum += entry.bytes;
  return sum;
};

const generationOf = (meta: { readonly bootstrapGeneration?: number }) =>
  meta.bootstrapGeneration === undefined ? {} : { bootstrapGeneration: meta.bootstrapGeneration };

const trustedCheckpoint = (meta: SyncMeta | undefined): SyncSeq | undefined =>
  meta === undefined || meta.incomplete ? undefined : meta.syncSeq;

const withoutRecordChanges = (request: CommitRequest): CommitRequest =>
  request.outbox === undefined ? {} : { outbox: request.outbox };

const pruneHydratedScopes = (
  scopes: Readonly<Record<string, ScopeCheckpoint>> | undefined,
  removed: ReadonlySet<string>,
): HydratedScopesMap | undefined => {
  if (scopes === undefined) return undefined;
  const next: Record<string, ScopeCheckpoint> = {};
  let count = 0;
  for (const [scope, checkpoint] of Object.entries(scopes)) {
    if (removed.has(scope)) continue;
    next[scope] = checkpoint;
    count += 1;
  }
  return count === 0 ? undefined : next;
};

const sameHydratedScopes = (
  a: Readonly<Record<string, ScopeCheckpoint>> | undefined,
  b: Readonly<Record<string, ScopeCheckpoint>> | undefined,
): boolean => {
  if (a === b) return true;
  if (a === undefined || b === undefined) return false;
  const aKeys = Object.keys(a);
  const bKeys = Object.keys(b);
  if (aKeys.length !== bKeys.length) return false;
  for (const key of aKeys) {
    const av = a[key];
    const bv = b[key];
    if (
      av === undefined ||
      bv === undefined ||
      av.seq !== bv.seq ||
      av.lastUsedAt !== bv.lastUsedAt
    ) {
      return false;
    }
  }
  return true;
};

export const planCommit = (
  state: DriverState,
  requested: CommitRequest,
  budget: ClientMetadataBudget,
  now: number,
): BudgetPlan => {
  const checkpoint = trustedCheckpoint(state.meta);
  const regresses =
    requested.replaceAll === true &&
    requested.allowRegression !== true &&
    checkpoint !== undefined &&
    requested.meta !== undefined &&
    requested.meta.syncSeq < checkpoint;
  const request = regresses ? withoutRecordChanges(requested) : requested;
  const replaceAll = request.replaceAll === true;

  const baseHydratedScopes: Record<string, ScopeCheckpoint> =
    request.meta?.hydratedScopes !== undefined
      ? { ...request.meta.hydratedScopes }
      : replaceAll
        ? {}
        : { ...state.meta?.hydratedScopes };

  const outbox = planOutbox(state.outbox, request.outbox ?? {}, now, checkpoint);
  const outboxBytes = outboxTotal(outbox.rows);
  const projectedMeta: SyncMeta | undefined =
    request.meta === undefined
      ? state.meta
      : {
          syncSeq: request.meta.syncSeq,
          schemaVersion: request.meta.schemaVersion,
          ...generationOf(request.meta),
          incomplete: false,
          ...(Object.keys(baseHydratedScopes).length === 0
            ? {}
            : { hydratedScopes: baseHydratedScopes }),
        };
  const auxBytes = outboxBytes + metaBytes(projectedMeta);
  if (auxBytes > budget.maxBytes) return { _tag: "Exceeded", bytes: auxBytes };
  const capBytes = budget.maxBytes - auxBytes;

  const previous = new Map(state.index.map((entry) => [entry.key, entry]));
  const entries = new Map(replaceAll ? [] : previous);
  const staleAgainst = (
    key: string,
    seq: SyncSeq | undefined,
    force: boolean,
    tier: RecordTier | undefined,
    scope: SyncScope | undefined,
  ): boolean => {
    if (replaceAll || seq === undefined) return false;
    const existing = previous.get(key)?.seq;
    if (existing !== undefined && seq < existing) return true;
    const effectiveScope = scope !== undefined ? scope : previous.get(key)?.scope;
    const effectiveTier = tier !== undefined ? tier : previous.get(key)?.tier;
    if (effectiveTier === 1 && effectiveScope !== null && effectiveScope !== undefined) {
      const scopeCheckpoint = state.meta?.hydratedScopes?.[effectiveScope]?.seq;
      if (scopeCheckpoint !== undefined && scopeCheckpoint > 0) {
        return force ? seq < scopeCheckpoint : seq <= scopeCheckpoint;
      }
      if (force) return false;
    }
    if (
      checkpoint !== undefined &&
      checkpoint > 0 &&
      (force ? seq < checkpoint : seq <= checkpoint)
    ) {
      return true;
    }
    return false;
  };

  const explicitDeletes = new Set<string>();
  for (const { key, seq, force, scope } of request.deletes ?? []) {
    if (staleAgainst(key, seq, force === true, undefined, scope)) continue;
    explicitDeletes.add(key);
    entries.delete(key);
  }

  const stored = new Map<string, StoredRecord>();
  for (const { record, tier, seq, force } of request.puts ?? []) {
    const key = recordKey(record);
    if (staleAgainst(key, seq, force === true, tier, record.scope)) continue;
    const entry: StoredRecord = {
      key,
      entity: record.entity,
      id: record.id,
      scope: record.scope,
      value: record.value,
      updatedAt: record.updatedAt,
      tier,
      bytes: storedRecordBytes(record),
      lastUsedAt: now,
      ...(seq === undefined ? {} : { seq }),
    };
    stored.set(key, entry);
    entries.set(key, entry);
  }

  const rejected: Array<string> = [];
  const evictedScopeSet = new Set<ScopeId>();
  let budgetIncomplete = false;
  let incomplete = (!replaceAll && state.meta?.incomplete === true) || request.incomplete === true;
  for (const [key, entry] of stored) {
    if (entry.bytes <= capBytes) continue;
    rejected.push(key);
    entries.delete(key);
    stored.delete(key);
    if (entry.tier === 0) {
      budgetIncomplete = true;
      incomplete = true;
    } else if (entry.scope !== null) {
      evictedScopeSet.add(entry.scope);
    }
  }

  const groupResult = enforceGroupLimits(entries, baseHydratedScopes, budget);
  for (const key of groupResult.evicted) entries.delete(key);
  for (const scope of groupResult.evictedScopes) evictedScopeSet.add(scope);

  const bytesResult = enforceByteCap(entries, baseHydratedScopes, capBytes);
  for (const scope of bytesResult.evictedScopes) evictedScopeSet.add(scope);
  if (bytesResult.pinnedEvicted) {
    budgetIncomplete = true;
    incomplete = true;
  }

  const evicted = [...groupResult.evicted, ...bytesResult.evicted].filter(
    (key) => !explicitDeletes.has(key),
  );
  for (const key of evicted) stored.delete(key);

  const deletes = new Set<string>();
  for (const key of [...explicitDeletes, ...evicted, ...rejected]) {
    if (!replaceAll && previous.has(key)) deletes.add(key);
  }

  const nextHydratedScopes = pruneHydratedScopes(
    Object.keys(baseHydratedScopes).length === 0 ? undefined : baseHydratedScopes,
    evictedScopeSet,
  );

  const baseMeta = request.meta ?? state.meta;
  let meta: SyncMeta | undefined;
  if (baseMeta === undefined) {
    meta = undefined;
  } else if (incomplete) {
    meta = {
      syncSeq: SyncSeq.make(0),
      schemaVersion: baseMeta.schemaVersion,
      ...generationOf(baseMeta),
      incomplete: true,
      ...(nextHydratedScopes === undefined ? {} : { hydratedScopes: nextHydratedScopes }),
    };
  } else if (
    request.meta === undefined ||
    (!replaceAll && checkpoint !== undefined && request.meta.syncSeq < checkpoint)
  ) {
    meta =
      state.meta === undefined
        ? undefined
        : sameHydratedScopes(state.meta.hydratedScopes, nextHydratedScopes)
          ? state.meta
          : {
              syncSeq: state.meta.syncSeq,
              schemaVersion: state.meta.schemaVersion,
              ...generationOf(state.meta),
              incomplete: state.meta.incomplete,
              ...(nextHydratedScopes === undefined ? {} : { hydratedScopes: nextHydratedScopes }),
            };
  } else {
    meta = {
      syncSeq: request.meta.syncSeq,
      schemaVersion: request.meta.schemaVersion,
      ...generationOf(request.meta),
      incomplete: false,
      ...(nextHydratedScopes === undefined ? {} : { hydratedScopes: nextHydratedScopes }),
    };
  }

  return {
    _tag: "Planned",
    write: {
      clearRecords: replaceAll,
      puts: Array.from(stored.values()),
      deletes: Array.from(deletes),
      ...(meta === undefined || meta === state.meta ? {} : { meta }),
      outboxPuts: outbox.puts,
      outboxDeletes: outbox.deletes,
    },
    result: {
      evicted,
      evictedScopes: Array.from(evictedScopeSet),
      rejected,
      incomplete,
      budgetIncomplete,
      usedBytes: totalBytes(entries.values()) + outboxBytes + metaBytes(meta),
      outbox: { rows: outbox.rows, settled: outbox.settled },
    },
  };
};

const noopWrite: DriverWrite = {
  clearRecords: false,
  puts: [],
  deletes: [],
  outboxPuts: [],
  outboxDeletes: [],
};

const inOrder = (stored: ReadonlyArray<StoredOutboxEntry>) =>
  stored.filter(isReadable).toSorted(byOrder);

export const makeSyncStorage = Effect.fnUntraced(function* (options: {
  readonly driver: StorageDriver;
  readonly namespace: StorageNamespace;
  readonly budget?: ClientMetadataBudget;
}) {
  const { driver, namespace } = options;
  const budget = options.budget ?? defaultClientMetadataBudget;

  const commit = Effect.fn("SyncStorage.commit")(function* (request: CommitRequest) {
    const now = yield* Clock.currentTimeMillis;
    const plan = yield* driver.transact((state) => {
      const planned = planCommit(state, request, budget, now);
      return [planned._tag === "Planned" ? planned.write : noopWrite, planned] as const;
    });
    if (plan._tag === "Exceeded") {
      return yield* new SyncStorageError({
        operation: "commit",
        message: `Metadata and outbox of ${plan.bytes} bytes exceed the ${budget.maxBytes} byte budget`,
      });
    }
    return plan.result;
  });

  const loadSnapshot = Effect.map(driver.readSnapshot, (snapshot): StorageSnapshot => ({
    records: snapshot.records,
    meta: Option.fromUndefinedOr(snapshot.meta),
    outbox: inOrder(snapshot.outbox),
  }));

  const readOutbox = Effect.map(driver.readOutbox, inOrder);

  const stats = Effect.map(driver.readState, (state): StorageUsage => {
    const tier1Groups = new Set(
      state.index.filter((entry) => entry.tier === 1).map((entry) => tier1Group(entry)),
    );
    return {
      bytes: totalBytes(state.index) + outboxTotal(state.outbox) + metaBytes(state.meta),
      records: state.index.length,
      tier1Groups: tier1Groups.size,
    };
  });

  yield* commit({});

  return SyncStorage.of({
    namespace,
    budget,
    loadSnapshot,
    readOutbox,
    commit,
    wipeUser: driver.wipeUser,
    stats,
  });
});

interface MemoryDatabase {
  readonly records: Map<string, StoredRecord>;
  readonly outbox: Map<MutationId, StoredOutboxEntry>;
  meta: SyncMeta | undefined;
}

export interface MemoryDisk {
  readonly databases: Map<string, MemoryDatabase>;
  readonly totalBytes: () => number;
  readonly databaseNames: () => ReadonlyArray<string>;
}

export const makeMemoryDisk = (): MemoryDisk => {
  const databases = new Map<string, MemoryDatabase>();
  return {
    databases,
    totalBytes: () => {
      let sum = 0;
      for (const database of databases.values()) {
        sum +=
          totalBytes(database.records.values()) +
          metaBytes(database.meta) +
          outboxTotal(database.outbox.values());
      }
      return sum;
    },
    databaseNames: () => Array.from(databases.keys()),
  };
};

export const toIndexEntry = (record: StoredRecord): IndexEntry => ({
  key: record.key,
  scope: record.scope,
  tier: record.tier,
  bytes: record.bytes,
  lastUsedAt: record.lastUsedAt,
  ...(record.seq === undefined ? {} : { seq: record.seq }),
});

const decodeStoredOutboxEntry = Schema.decodeUnknownOption(StoredOutboxEntry);

const normalizeLegacyScopeValue = (value: unknown): unknown =>
  typeof value === "string" && value.length > 0 && !value.includes(":") ? `repo:${value}` : value;

const isObjectRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const normalizeLegacyPatch = (raw: unknown): unknown => {
  if (!isObjectRecord(raw) || !("scope" in raw)) return raw;
  const scope = raw.scope;
  if (scope === undefined || scope === null) return raw;
  return { ...raw, scope: normalizeLegacyScopeValue(scope) };
};

export const normalizeLegacyOutboxEntry = (raw: unknown): Option.Option<StoredOutboxEntry> => {
  if (!isObjectRecord(raw)) return Option.none();
  const rawMutation = raw.mutation;
  if (!isObjectRecord(rawMutation)) return Option.none();
  const normalizedMutation: Record<string, unknown> = {
    ...rawMutation,
    ...(Array.isArray(rawMutation.patches)
      ? { patches: rawMutation.patches.map(normalizeLegacyPatch) }
      : {}),
    ...("scope" in rawMutation && rawMutation.scope !== undefined && rawMutation.scope !== null
      ? { scope: normalizeLegacyScopeValue(rawMutation.scope) }
      : {}),
  };
  return Option.map(
    decodeStoredOutboxEntry({ ...raw, mutation: normalizedMutation }),
    (decoded): StoredOutboxEntry => ({
      ...decoded,
      bytes: mutationBytes(decoded.mutation),
    }),
  );
};
export const memoryDriver = (
  disk: MemoryDisk,
  namespace: StorageNamespace,
  storagePrefix: string = defaultStoragePrefix,
): StorageDriver => {
  const name = namespaceName(namespace, storagePrefix);
  const prefix = namespaceUserPrefix(namespace, storagePrefix);
  const migratedOutbox: Array<StoredOutboxEntry> = [];
  const staleNames: Array<string> = [];
  for (const existing of Array.from(disk.databases.keys())) {
    if (!existing.startsWith(prefix) || existing === name) continue;
    staleNames.push(existing);
    const oldDb = disk.databases.get(existing);
    if (oldDb === undefined) continue;
    const oldEntries = Array.from(oldDb.outbox.values()).toSorted(byOrder);
    for (const rawEntry of oldEntries) {
      const normalized = normalizeLegacyOutboxEntry(rawEntry);
      if (Option.isSome(normalized)) migratedOutbox.push(normalized.value);
    }
  }
  const database = (): MemoryDatabase => {
    const known = disk.databases.get(name);
    if (known !== undefined) return known;
    const created: MemoryDatabase = { records: new Map(), outbox: new Map(), meta: undefined };
    disk.databases.set(name, created);
    return created;
  };
  if (migratedOutbox.length > 0) {
    const target = database();
    let order = Math.max(-1, ...Array.from(target.outbox.values(), (entry) => entry.order));
    for (const entry of migratedOutbox) {
      if (target.outbox.has(entry.mutationId)) continue;
      order += 1;
      target.outbox.set(entry.mutationId, { ...entry, order });
    }
  }
  for (const existing of staleNames) disk.databases.delete(existing);
  const readState = (): DriverState => {
    const db = database();
    return {
      index: Array.from(db.records.values(), toIndexEntry),
      meta: db.meta,
      outbox: Array.from(db.outbox.values()),
    };
  };
  return {
    readSnapshot: Effect.sync(() => {
      const db = database();
      return {
        records: Array.from(db.records.values()),
        meta: db.meta,
        outbox: Array.from(db.outbox.values()),
      };
    }),
    readOutbox: Effect.sync(() => Array.from(database().outbox.values())),
    readState: Effect.sync(readState),
    transact: (plan) =>
      Effect.sync(() => {
        const [write, value] = plan(readState());
        const db = database();
        if (write.clearRecords) db.records.clear();
        for (const key of write.deletes) db.records.delete(key);
        for (const record of write.puts) db.records.set(record.key, record);
        if (write.meta !== undefined) db.meta = write.meta;
        for (const mutationId of write.outboxDeletes) db.outbox.delete(mutationId);
        for (const entry of write.outboxPuts) db.outbox.set(entry.mutationId, entry);
        return value;
      }),
    wipeUser: Effect.sync(() => {
      for (const existing of Array.from(disk.databases.keys())) {
        if (existing.startsWith(prefix)) disk.databases.delete(existing);
      }
    }),
  };
};

export const memoryStorage = (options: {
  readonly disk: MemoryDisk;
  readonly namespace: StorageNamespace;
  readonly budget?: ClientMetadataBudget;
  readonly storagePrefix?: string;
}): Layer.Layer<SyncStorage, SyncStorageError> =>
  Layer.effect(
    SyncStorage,
    Effect.suspend(() =>
      makeSyncStorage({
        driver: memoryDriver(options.disk, options.namespace, options.storagePrefix),
        namespace: options.namespace,
        ...(options.budget === undefined ? {} : { budget: options.budget }),
      }),
    ),
  );
