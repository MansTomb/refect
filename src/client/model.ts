import { Effect, Option, Schema } from "effect";
import { SecureRandom } from "effect/crypto";
import { estimateUtf8Bytes } from "../budget";
import {
  EntityId,
  EntityKind,
  MutationEnvelope,
  MutationId,
  SyncScope,
  SyncSeq,
  entityCompositeKey,
  type SyncRecord,
} from "../protocol";

export const RecordTier = Schema.Literals([0, 1]);
export type RecordTier = typeof RecordTier.Type;

export const StoredRecord = Schema.Struct({
  key: Schema.String,
  entity: EntityKind,
  id: EntityId,
  scope: SyncScope,
  value: Schema.Unknown,
  updatedAt: Schema.Number,
  tier: RecordTier,
  bytes: Schema.Number,
  lastUsedAt: Schema.Number,
  seq: Schema.optionalKey(SyncSeq),
});
export interface StoredRecord extends Schema.Schema.Type<typeof StoredRecord> {}

export const OptimisticPatch = Schema.TaggedUnion({
  Upsert: { entity: EntityKind, id: EntityId, scope: SyncScope, value: Schema.Unknown },
  Merge: {
    entity: EntityKind,
    id: EntityId,
    scope: Schema.optionalKey(SyncScope),
    fields: Schema.Record(Schema.String, Schema.Unknown),
  },
  Delete: { entity: EntityKind, id: EntityId },
});
export type OptimisticPatch = typeof OptimisticPatch.Type;

export const EntityRef = Schema.Struct({ entity: EntityKind, id: EntityId });
export interface EntityRef extends Schema.Schema.Type<typeof EntityRef> {}

export const entityRef = (entity: string, id: string): EntityRef => ({ entity, id });

export const refKey = (ref: EntityRef): string => entityCompositeKey(ref.entity, ref.id);

export const PendingMutation = Schema.Struct({
  envelope: MutationEnvelope,
  patches: Schema.Array(OptimisticPatch),
  coalesceKey: Schema.optionalKey(Schema.String),
  scope: Schema.optionalKey(SyncScope),
  creates: Schema.optionalKey(Schema.Array(EntityRef)),
  dependsOn: Schema.optionalKey(Schema.Array(EntityRef)),
  after: Schema.optionalKey(Schema.Literal("scope")),
});
export interface PendingMutation extends Schema.Schema.Type<typeof PendingMutation> {}

export const ScopeCheckpoint = Schema.Struct({
  seq: SyncSeq,
  lastUsedAt: Schema.Number,
});
export interface ScopeCheckpoint extends Schema.Schema.Type<typeof ScopeCheckpoint> {}

export const HydratedScopesMap = Schema.Record(Schema.String, ScopeCheckpoint);
export type HydratedScopesMap = typeof HydratedScopesMap.Type;

export const SyncCheckpoint = Schema.Struct({
  syncSeq: SyncSeq,
  schemaVersion: Schema.Int,
  bootstrapGeneration: Schema.optionalKey(Schema.Int),
  hydratedScopes: Schema.optionalKey(HydratedScopesMap),
});
export interface SyncCheckpoint extends Schema.Schema.Type<typeof SyncCheckpoint> {}

export const SyncMeta = Schema.Struct({
  syncSeq: SyncSeq,
  schemaVersion: Schema.Int,
  bootstrapGeneration: Schema.optionalKey(Schema.Int),
  incomplete: Schema.Boolean,
  hydratedScopes: Schema.optionalKey(HydratedScopesMap),
});
export interface SyncMeta extends Schema.Schema.Type<typeof SyncMeta> {}

export interface StorageNamespace {
  readonly appNamespace: string;
  readonly userId: string;
  readonly schemaVersion: number;
}

export type ConnectionState = "connecting" | "live" | "reconnecting" | "offline";

export type DelayReason = "slow" | "retrying" | "offline";

export type OutboxHealth =
  | { readonly _tag: "Idle" }
  | { readonly _tag: "Syncing"; readonly pendingCount: number; readonly oldestAt: number }
  | {
      readonly _tag: "Delayed";
      readonly pendingCount: number;
      readonly oldestAt: number;
      readonly reason: DelayReason;
    };

export const outboxIdle: OutboxHealth = { _tag: "Idle" };

export const sameHealth = (a: OutboxHealth, b: OutboxHealth): boolean => {
  if (a._tag === "Idle" || b._tag === "Idle") return a._tag === b._tag;
  if (a._tag !== b._tag || a.pendingCount !== b.pendingCount || a.oldestAt !== b.oldestAt) {
    return false;
  }
  return a._tag !== "Delayed" || b._tag !== "Delayed" || a.reason === b.reason;
};

export interface SyncStatus {
  readonly hydrated: boolean;
  readonly syncSeq: SyncSeq;
  readonly connection: ConnectionState;
  readonly pendingMutations: number;
  readonly outbox: OutboxHealth;
}

export class SyncStorageError extends Schema.TaggedError<SyncStorageError>()("SyncStorageError", {
  operation: Schema.String,
  message: Schema.String,
}) {}

export class SyncTransportError extends Schema.TaggedError<SyncTransportError>()(
  "SyncTransportError",
  {
    reason: Schema.Literals(["offline", "disconnected", "hub-changed", "protocol", "timeout"]),
    message: Schema.String,
  },
) {}

export const MutationSettlement = Schema.TaggedUnion({
  Applied: { syncSeq: SyncSeq },
  Rejected: {
    code: Schema.String,
    message: Schema.String,
    causedBy: Schema.optionalKey(MutationId),
  },
  Superseded: { by: MutationId },
  Evicted: { scope: Schema.String },
  Cancelled: {},
});
export type MutationSettlement = typeof MutationSettlement.Type;

export const OutboxRowState = Schema.TaggedUnion({
  Queued: {},
  Sent: {},
  Settled: { settlement: MutationSettlement, at: Schema.Number },
});
export type OutboxRowState = typeof OutboxRowState.Type;

export const tabProtocol = 1;

export const StoredOutboxEntry = Schema.Struct({
  mutationId: MutationId,
  order: Schema.Number,
  bytes: Schema.Number,
  mutation: PendingMutation,
  state: OutboxRowState.pipe(Schema.withDecodingDefaultKey(Effect.succeed({ _tag: "Queued" }))),
  protocol: Schema.optionalKey(Schema.Int),
});
export interface StoredOutboxEntry extends Schema.Schema.Type<typeof StoredOutboxEntry> {}

export const DispatchPhase = Schema.Literals(["queued", "sending", "retrying"]);
export type DispatchPhase = typeof DispatchPhase.Type;

export interface MutationHandle {
  readonly mutationId: MutationId;
  readonly settled: Effect.Effect<MutationSettlement>;
  readonly awaitObserved: Effect.Effect<MutationSettlement>;
}

export interface CascadedMutation {
  readonly mutationId: MutationId;
  readonly kind: string;
  readonly patches: ReadonlyArray<OptimisticPatch>;
}

export interface MutationRejection extends CascadedMutation {
  readonly code: string;
  readonly message: string;
  readonly cascaded: ReadonlyArray<CascadedMutation>;
  readonly observed: boolean;
}

export const recordKey = (record: { readonly entity: string; readonly id: string }): string =>
  entityCompositeKey(record.entity, record.id);

export const patchKey = (patch: OptimisticPatch): string =>
  entityCompositeKey(patch.entity, patch.id);

const encodeJsonText = Schema.encodeOption(Schema.fromJsonString(Schema.Unknown));

const jsonBytes = (value: unknown): number =>
  estimateUtf8Bytes(Option.getOrElse(encodeJsonText(value), () => ""));

const storedRowBookkeepingBytes = jsonBytes({
  key: "",
  entity: "",
  id: "",
  scope: "",
  value: null,
  updatedAt: Number.MAX_SAFE_INTEGER,
  tier: 0,
  bytes: Number.MAX_SAFE_INTEGER,
  lastUsedAt: Number.MAX_SAFE_INTEGER,
  seq: Number.MAX_SAFE_INTEGER,
});

export const storedRecordBytes = (record: SyncRecord): number => {
  const identity = jsonBytes([recordKey(record), record.entity, record.id, record.scope]);
  const value = jsonBytes(record.value);
  return 2 * (storedRowBookkeepingBytes + identity) + value;
};

export const mutationBytes = (mutation: PendingMutation): number => jsonBytes(mutation);

export const metaBytes = (meta: SyncMeta | undefined): number =>
  meta === undefined ? 0 : jsonBytes(meta);

export const toSyncRecord = (stored: StoredRecord): SyncRecord => ({
  entity: stored.entity,
  id: stored.id,
  scope: stored.scope,
  value: stored.value,
  updatedAt: stored.updatedAt,
});

export const randomUuid: Effect.Effect<string> = Effect.flatMap(
  SecureRandom.SecureRandom,
  (random) => random.uuidV4(),
).pipe(Effect.provide(SecureRandom.layerWebCrypto));

export const makeMutationId: Effect.Effect<MutationId> = Effect.map(randomUuid, MutationId.make);
