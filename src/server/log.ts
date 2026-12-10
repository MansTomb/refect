import { Context, type Duration, type Effect, Metric, type Stream } from "effect";
import type { SqlClient, SqlError } from "effect/sql";
import type { ServerLogBudget } from "../budget";
import type { MutationId, ScopeId, SyncDelta, SyncOp, SyncScope, SyncSeq } from "../protocol";

export interface SyncLogEntryInput {
  readonly entity: string;
  readonly id: string;
  readonly scope: SyncScope;
  readonly op: SyncOp;
  readonly ownerId: string | null;
  readonly value: unknown;
  readonly ackMutationId?: MutationId | null | undefined;
}

export interface SyncLogRow {
  readonly seq: SyncSeq;
  readonly entity: string;
  readonly id: string;
  readonly scope: SyncScope;
  readonly op: SyncOp;
  readonly ownerId: string | null;
  readonly value: unknown;
  readonly ackMutationId: MutationId | null;
  readonly at: number;
}

export type ReadSinceResult =
  | { readonly _tag: "Compacted"; readonly floorSeq: SyncSeq; readonly lastSeq: SyncSeq }
  | { readonly _tag: "Rows"; readonly rows: ReadonlyArray<SyncLogRow>; readonly lastSeq: SyncSeq };

export interface SyncLogStats {
  readonly count: number;
  readonly floorSeq: SyncSeq;
  readonly lastSeq: SyncSeq;
}

export interface SyncLogService {
  readonly head: Stream.Stream<SyncSeq>;
  readonly append: (
    entries: ReadonlyArray<SyncLogEntryInput>,
  ) => Effect.Effect<ReadonlyArray<SyncLogRow>>;
  readonly readSince: (sinceSeq: SyncSeq) => Effect.Effect<ReadSinceResult>;
  readonly readScopeSince: (scope: ScopeId, sinceSeq: SyncSeq) => Effect.Effect<ReadSinceResult>;
  readonly currentSeq: Effect.Effect<SyncSeq>;
  readonly stats: Effect.Effect<SyncLogStats>;
  readonly compact: (options?: {
    readonly ackRetentionMs?: number | undefined;
  }) => Effect.Effect<number>;
}

export class SyncLog extends Context.Service<SyncLog, SyncLogService>()("refect/SyncLog") {}

export const syncLogCompactedRows = Metric.counter("sync.log.compacted_rows", {
  description: "Rows deleted from sync_log by compaction (rows)",
  incremental: true,
});

export const syncLogRows = Metric.gauge("sync.log.rows", {
  description: "Rows in sync_log after compaction (rows)",
});

export const toSyncDelta = (row: SyncLogRow, opOverride?: SyncOp): SyncDelta => {
  const op = opOverride ?? row.op;
  return {
    seq: row.seq,
    entity: row.entity,
    id: row.id,
    scope: row.scope,
    op,
    value: op === "delete" ? null : row.value,
    ackMutationId: row.ackMutationId,
    at: row.at,
  };
};

export type SyncSqlReader = <A, E, R>(
  use: (sql: SqlClient.SqlClient) => Effect.Effect<A, E, R>,
) => Effect.Effect<A, E | SqlError.SqlError, R>;

export interface SyncLogOptions {
  readonly budget?: ServerLogBudget;
  readonly compactInterval?: Duration.Input;
  readonly readSql?: SyncSqlReader;
}
