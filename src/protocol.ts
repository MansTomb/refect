import { Schema } from "effect";

export const SyncSeq = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)).pipe(
  Schema.brand("SyncSeq"),
);
export type SyncSeq = typeof SyncSeq.Type;

export const syncSeqZero: SyncSeq = SyncSeq.make(0);

export const EntityKind = Schema.String.check(Schema.isNonEmpty(), Schema.isMaxLength(64));
export type EntityKind = typeof EntityKind.Type;

export const EntityId = Schema.String.check(Schema.isNonEmpty(), Schema.isMaxLength(256));
export type EntityId = typeof EntityId.Type;

export const ScopeId = Schema.String.check(Schema.isNonEmpty(), Schema.isMaxLength(128)).pipe(
  Schema.brand("ScopeId"),
);
export type ScopeId = typeof ScopeId.Type;

export const SyncScope = Schema.NullOr(ScopeId);
export type SyncScope = typeof SyncScope.Type;

const ScopeKindSegment = Schema.String.check(Schema.isPattern(/^[^:\s]+$/));
const ScopeValueSegment = Schema.String.check(Schema.isNonEmpty());
const decodeScopeKindSegment = Schema.decodeUnknownSync(ScopeKindSegment);
const decodeScopeValueSegment = Schema.decodeUnknownSync(ScopeValueSegment);
const decodeScopeIdSync = Schema.decodeUnknownSync(ScopeId);

export const scopeId = (kind: string, id: string): ScopeId =>
  decodeScopeIdSync(`${decodeScopeKindSegment(kind)}:${decodeScopeValueSegment(id)}`);

export const SyncStreamId = Schema.String.check(Schema.isNonEmpty(), Schema.isMaxLength(128)).pipe(
  Schema.brand("SyncStreamId"),
);
export type SyncStreamId = typeof SyncStreamId.Type;

export const ScopeCursor = Schema.Struct({
  scope: ScopeId,
  sinceSeq: SyncSeq,
});
export interface ScopeCursor extends Schema.Schema.Type<typeof ScopeCursor> {}

export const MutationId = Schema.String.check(Schema.isNonEmpty(), Schema.isMaxLength(128)).pipe(
  Schema.brand("MutationId"),
);
export type MutationId = typeof MutationId.Type;

export const ClientId = Schema.String.check(Schema.isNonEmpty(), Schema.isMaxLength(128)).pipe(
  Schema.brand("ClientId"),
);
export type ClientId = typeof ClientId.Type;

export const SyncOp = Schema.Literals(["upsert", "delete"]);
export type SyncOp = typeof SyncOp.Type;

export const SyncRecord = Schema.Struct({
  entity: EntityKind,
  id: EntityId,
  scope: SyncScope,
  value: Schema.Unknown,
  updatedAt: Schema.Number,
});
export interface SyncRecord extends Schema.Schema.Type<typeof SyncRecord> {}

export const SyncDelta = Schema.Struct({
  seq: SyncSeq,
  entity: EntityKind,
  id: EntityId,
  scope: SyncScope,
  op: SyncOp,
  value: Schema.Unknown,
  ackMutationId: Schema.NullOr(MutationId),
  at: Schema.Number,
});
export interface SyncDelta extends Schema.Schema.Type<typeof SyncDelta> {}

export const SyncBootstrap = Schema.Struct({
  syncSeq: SyncSeq,
  schemaVersion: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  records: Schema.Array(SyncRecord),
  serverTime: Schema.Number,
});
export interface SyncBootstrap extends Schema.Schema.Type<typeof SyncBootstrap> {}

export const ResetReason = Schema.Literal("compacted");
export type ResetReason = typeof ResetReason.Type;

const scopeHydrateFields = {
  scope: ScopeId,
  records: Schema.Array(SyncRecord),
  syncSeq: SyncSeq,
};

const scopeDeltasFields = {
  sinceSeq: Schema.optionalKey(SyncSeq),
  scope: ScopeId,
  deltas: Schema.Array(SyncDelta),
  syncSeq: SyncSeq,
};

export const SyncPacket = Schema.TaggedUnion({
  Bootstrap: { snapshot: SyncBootstrap },
  DeltaBatch: { deltas: Schema.Array(SyncDelta), syncSeq: SyncSeq },
  Delta: { delta: SyncDelta },
  ScopeHydrate: scopeHydrateFields,
  ScopeDeltas: scopeDeltasFields,
  ScopeEvict: {
    scope: ScopeId,
    syncSeq: SyncSeq,
  },
  Reset: { reason: ResetReason, snapshot: SyncBootstrap },
});
export type SyncPacket = typeof SyncPacket.Type;

export const ScopePrefetchResult = Schema.TaggedUnion({
  ScopeHydrate: scopeHydrateFields,
  ScopeDeltas: scopeDeltasFields,
});
export type ScopePrefetchResult = typeof ScopePrefetchResult.Type;

export const MutationEnvelope = Schema.Struct({
  mutationId: MutationId,
  clientId: ClientId,
  kind: EntityKind,
  payload: Schema.Unknown,
  createdAt: Schema.Number,
});
export interface MutationEnvelope extends Schema.Schema.Type<typeof MutationEnvelope> {}

export const MutationOutcome = Schema.TaggedUnion({
  Applied: { mutationId: MutationId, syncSeq: SyncSeq },
  Rejected: {
    mutationId: MutationId,
    code: Schema.String,
    message: Schema.String,
  },
});
export type MutationOutcome = typeof MutationOutcome.Type;

export const entityCompositeKey = (entity: string, id: string): string => `${entity}\u0000${id}`;
