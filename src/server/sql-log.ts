import {
  Clock,
  Duration,
  Effect,
  Metric,
  Queue,
  Schedule,
  Schema,
  SchemaTransformation,
  SubscriptionRef,
} from "effect";
import { SqlClient, type SqlError, type Statement } from "effect/sql";
import { defaultServerLogBudget } from "../budget";
import { MutationId, SyncOp, SyncScope, SyncSeq, syncSeqZero, type ScopeId } from "../protocol";
import {
  SyncLog,
  syncLogCompactedRows,
  syncLogRows,
  type ReadSinceResult,
  type SyncLogEntryInput,
  type SyncLogOptions,
  type SyncLogRow,
  type SyncLogStats,
  type SyncSqlReader,
} from "./log";

export type SeqColumn = "floor_seq" | "last_seq";

export interface SyncLogDialect {
  readonly createSchema: Effect.Effect<void, SqlError.SqlError, SqlClient.SqlClient>;
  readonly nullSafeEquals: (
    sql: SqlClient.SqlClient,
    left: string,
    right: string,
  ) => Statement.Fragment;
  readonly raiseTo: (
    sql: SqlClient.SqlClient,
    column: SeqColumn,
    value: number,
  ) => Statement.Fragment;
  readonly serializeAppends: Effect.Effect<void, SqlError.SqlError, SqlClient.SqlClient>;
}

const SqlInteger = Schema.Union([
  Schema.Number,
  Schema.NumberFromString,
  Schema.BigInt.pipe(
    Schema.decodeTo(
      Schema.Number,
      SchemaTransformation.transform({ decode: Number, encode: globalThis.BigInt }),
    ),
  ),
]);

const RawLogRow = Schema.Struct({
  seq: SqlInteger,
  entity: Schema.String,
  entity_id: Schema.String,
  scope: Schema.NullOr(Schema.String),
  op: SyncOp,
  owner_id: Schema.NullOr(Schema.String),
  payload_json: Schema.NullOr(Schema.String),
  ack_mutation_id: Schema.NullOr(Schema.String),
  at: SqlInteger,
});

const MetaRow = Schema.Struct({
  floor_seq: SqlInteger,
  last_seq: SqlInteger,
});

const CountRow = Schema.Struct({
  count: SqlInteger,
});

const MaxSeqRow = Schema.Struct({
  max_seq: Schema.NullOr(SqlInteger),
});

const IdRow = Schema.Struct({
  seq: SqlInteger,
});

const decodeLogRows = Schema.decodeUnknownEffect(Schema.Array(RawLogRow));
const decodeMetaRows = Schema.decodeUnknownEffect(Schema.Array(MetaRow));
const decodeCountRows = Schema.decodeUnknownEffect(Schema.Array(CountRow));
const decodeMaxSeqRows = Schema.decodeUnknownEffect(Schema.Array(MaxSeqRow));
const decodeIdRows = Schema.decodeUnknownEffect(Schema.Array(IdRow));
const decodeSyncScope = Schema.decodeUnknownEffect(SyncScope);
const JsonPayload = Schema.fromJsonString(Schema.Unknown);
const decodeJsonPayload = Schema.decodeUnknownEffect(JsonPayload);
const encodeJsonPayload = Schema.encodeEffect(JsonPayload);

const normalizeLegacyScope = (raw: string | null): string | null =>
  raw === null || raw.includes(":") ? raw : `repo:${raw}`;

const toSyncLogRow = (
  row: Schema.Schema.Type<typeof RawLogRow>,
): Effect.Effect<SyncLogRow, Schema.SchemaError> =>
  Effect.gen(function* () {
    const scope = yield* decodeSyncScope(normalizeLegacyScope(row.scope));
    const value = row.payload_json === null ? null : yield* decodeJsonPayload(row.payload_json);
    return {
      seq: SyncSeq.make(row.seq),
      entity: row.entity,
      id: row.entity_id,
      scope,
      op: row.op,
      ownerId: row.owner_id,
      value,
      ackMutationId: row.ack_mutation_id === null ? null : MutationId.make(row.ack_mutation_id),
      at: row.at,
    };
  });

export const makeSqlSyncLog = (dialect: SyncLogDialect, options: SyncLogOptions = {}) =>
  Effect.gen(function* () {
    const budget = options.budget ?? defaultServerLogBudget;
    const compactInterval = Duration.fromInputUnsafe(
      options.compactInterval ?? Duration.minutes(5),
    );
    const sql = yield* SqlClient.SqlClient;
    const read: SyncSqlReader = options.readSql ?? ((use) => use(sql));

    const readMeta = (client: SqlClient.SqlClient = sql) =>
      Effect.gen(function* () {
        const rows = yield* client`SELECT floor_seq, last_seq FROM sync_log_meta WHERE id = 1`.pipe(
          Effect.flatMap(decodeMetaRows),
        );
        const row = rows[0];
        return {
          floorSeq: SyncSeq.make(row?.floor_seq ?? 0),
          lastSeq: SyncSeq.make(row?.last_seq ?? 0),
        };
      });

    const compact = Effect.fn("SyncLog.compact")(function* (retention?: {
      readonly ackRetentionMs?: number | undefined;
    }) {
      const now = yield* Clock.currentTimeMillis;
      const ackCutoff = now - (retention?.ackRetentionMs ?? 5 * 60 * 1000);
      const ageCutoff = now - budget.maxAgeMs;

      const result = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            let removed = 0;

            const dedupeRows = yield* sql`
            DELETE FROM sync_log
            WHERE seq IN (
              SELECT older.seq FROM sync_log older
              WHERE older.at < ${ackCutoff}
                AND EXISTS (
                  SELECT 1 FROM sync_log newer
                  WHERE newer.entity = older.entity
                    AND newer.entity_id = older.entity_id
                    AND newer.seq > older.seq
                    AND ${dialect.nullSafeEquals(sql, "newer.scope", "older.scope")}
                    AND ${dialect.nullSafeEquals(sql, "newer.owner_id", "older.owner_id")}
                )
            )
            RETURNING seq
          `.pipe(Effect.flatMap(decodeIdRows));
            removed += dedupeRows.length;

            let maxPrunedSeq = 0;

            const ageRows = yield* sql`
            SELECT MAX(seq) AS max_seq FROM sync_log WHERE at < ${ageCutoff}
          `.pipe(Effect.flatMap(decodeMaxSeqRows));
            const ageMax = ageRows[0]?.max_seq ?? null;
            if (ageMax !== null) {
              const deletedAge = yield* sql`
              DELETE FROM sync_log WHERE seq <= ${ageMax} RETURNING seq
            `.pipe(Effect.flatMap(decodeIdRows));
              removed += deletedAge.length;
              maxPrunedSeq = Math.max(maxPrunedSeq, ageMax);
            }

            const totalRows = yield* sql`SELECT count(*) AS count FROM sync_log`.pipe(
              Effect.flatMap(decodeCountRows),
            );
            const total = totalRows[0]?.count ?? 0;
            let trimmed = 0;
            if (total > budget.maxRows) {
              const excess = total - budget.maxRows;
              const excessRows = yield* sql`
              SELECT MAX(seq) AS max_seq FROM (
                SELECT seq FROM sync_log ORDER BY seq ASC LIMIT ${excess}
              ) AS excess_rows
            `.pipe(Effect.flatMap(decodeMaxSeqRows));
              const excessMax = excessRows[0]?.max_seq ?? null;
              if (excessMax !== null) {
                const deletedExcess = yield* sql`
                DELETE FROM sync_log WHERE seq <= ${excessMax} RETURNING seq
              `.pipe(Effect.flatMap(decodeIdRows));
                removed += deletedExcess.length;
                trimmed = deletedExcess.length;
                maxPrunedSeq = Math.max(maxPrunedSeq, excessMax);
              }
            }

            if (maxPrunedSeq > 0) {
              yield* sql`
              UPDATE sync_log_meta
              SET floor_seq = ${dialect.raiseTo(sql, "floor_seq", maxPrunedSeq)}
              WHERE id = 1
            `;
            }

            return { removed, rows: total - trimmed };
          }),
        )
        .pipe(Effect.orDie);
      yield* Metric.update(syncLogCompactedRows, result.removed);
      yield* Metric.update(syncLogRows, result.rows);
      return result.removed;
    });

    yield* dialect.createSchema.pipe(Effect.provideService(SqlClient.SqlClient, sql), Effect.orDie);
    yield* compact();
    const head = yield* SubscriptionRef.make<SyncSeq>(
      (yield* readMeta().pipe(Effect.orDie)).lastSeq,
    );

    const compactRequests = yield* Queue.sliding<void>(1);
    let writesSinceCompact = 0;

    if (Duration.isFinite(compactInterval)) {
      yield* compact().pipe(
        Effect.ignoreCause({ log: "Warn", message: "Sync log compaction failed" }),
        Effect.repeat(Schedule.spaced(compactInterval)),
        Effect.delay(compactInterval),
        Effect.forkScoped,
      );
      yield* Effect.forever(
        Queue.take(compactRequests).pipe(
          Effect.andThen(
            compact().pipe(
              Effect.ignoreCause({ log: "Warn", message: "Sync log compaction failed" }),
            ),
          ),
        ),
      ).pipe(Effect.forkScoped);
    }

    const insert = (entry: SyncLogEntryInput, now: number) =>
      Effect.gen(function* () {
        const payloadJson =
          entry.op === "delete" || entry.value === undefined
            ? null
            : yield* encodeJsonPayload(entry.value);
        const ackMutationId = entry.ackMutationId ?? null;
        const rows = yield* sql`
          INSERT INTO sync_log (entity, entity_id, scope, op, owner_id, payload_json, ack_mutation_id, at)
          VALUES (${entry.entity}, ${entry.id}, ${entry.scope}, ${entry.op}, ${entry.ownerId}, ${payloadJson}, ${ackMutationId}, ${now})
          RETURNING seq
        `.pipe(Effect.flatMap(decodeIdRows));
        const seqNum = rows[0]?.seq;
        if (seqNum === undefined) {
          return yield* Effect.die(new Error("sync_log insert returned no seq"));
        }
        return {
          seq: SyncSeq.make(seqNum),
          entity: entry.entity,
          id: entry.id,
          scope: entry.scope,
          op: entry.op,
          ownerId: entry.ownerId,
          value: entry.op === "delete" ? null : entry.value,
          ackMutationId,
          at: now,
        } satisfies SyncLogRow;
      });

    const append = Effect.fn("SyncLog.append")(function* (
      entries: ReadonlyArray<SyncLogEntryInput>,
    ) {
      if (entries.length === 0) return [];
      const now = yield* Clock.currentTimeMillis;
      return yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* dialect.serializeAppends.pipe(Effect.provideService(SqlClient.SqlClient, sql));
            const inserted = yield* Effect.forEach(entries, (entry) => insert(entry, now));
            const targetSeq = inserted[inserted.length - 1]?.seq ?? syncSeqZero;
            yield* sql`
              UPDATE sync_log_meta
              SET last_seq = ${dialect.raiseTo(sql, "last_seq", targetSeq)}
              WHERE id = 1
            `;
            yield* sql.afterCommit(
              SubscriptionRef.update(head, (cur) => (targetSeq > cur ? targetSeq : cur)).pipe(
                Effect.andThen(
                  Effect.suspend(() => {
                    writesSinceCompact += inserted.length;
                    if (
                      !Duration.isFinite(compactInterval) ||
                      writesSinceCompact < budget.compactEveryWrites
                    ) {
                      return Effect.void;
                    }
                    writesSinceCompact = 0;
                    return Queue.offer(compactRequests, undefined);
                  }),
                ),
              ),
            );
            return inserted;
          }),
        )
        .pipe(Effect.orDie);
    });

    const readRows = (sinceSeq: SyncSeq, scope?: ScopeId) =>
      read((reader) =>
        reader.withTransaction(
          Effect.gen(function* () {
            const meta = yield* readMeta(reader);
            if (sinceSeq < meta.floorSeq || sinceSeq > meta.lastSeq) {
              return {
                _tag: "Compacted",
                floorSeq: meta.floorSeq,
                lastSeq: meta.lastSeq,
              } satisfies ReadSinceResult;
            }
            const legacyRepoScope =
              scope !== undefined && scope.startsWith("repo:")
                ? scope.slice("repo:".length)
                : undefined;
            const window = reader`seq > ${sinceSeq} AND seq <= ${meta.lastSeq}`;
            const filter =
              scope === undefined
                ? window
                : legacyRepoScope === undefined
                  ? reader`scope = ${scope} AND ${window}`
                  : reader`(scope = ${scope} OR scope = ${legacyRepoScope}) AND ${window}`;
            const rawRows = yield* reader`
            SELECT seq, entity, entity_id, scope, op, owner_id, payload_json, ack_mutation_id, at
            FROM sync_log
            WHERE ${filter}
            ORDER BY seq ASC
          `.pipe(Effect.flatMap(decodeLogRows));
            const rows = yield* Effect.forEach(rawRows, toSyncLogRow);
            return {
              _tag: "Rows",
              rows,
              lastSeq: meta.lastSeq,
            } satisfies ReadSinceResult;
          }),
        ),
      ).pipe(Effect.orDie);

    const readSince = Effect.fn("SyncLog.readSince")((sinceSeq: SyncSeq) => readRows(sinceSeq));

    const readScopeSince = Effect.fn("SyncLog.readScopeSince")(
      (scope: ScopeId, sinceSeq: SyncSeq) => readRows(sinceSeq, scope),
    );

    const currentSeq = read((reader) => Effect.map(readMeta(reader), (meta) => meta.lastSeq)).pipe(
      Effect.orDie,
    );

    const stats = read((reader) =>
      reader.withTransaction(
        Effect.gen(function* () {
          const meta = yield* readMeta(reader);
          const countRows = yield* reader`SELECT count(*) AS count FROM sync_log`.pipe(
            Effect.flatMap(decodeCountRows),
          );
          return {
            count: countRows[0]?.count ?? 0,
            floorSeq: meta.floorSeq,
            lastSeq: meta.lastSeq,
          } satisfies SyncLogStats;
        }),
      ),
    ).pipe(Effect.orDie);

    return SyncLog.of({
      head: SubscriptionRef.changes(head),
      append,
      readSince,
      readScopeSince,
      currentSeq,
      stats,
      compact,
    });
  });
