import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql";
import { SyncLog, type SyncLogOptions } from "./log";
import { makeSqlSyncLog, type SyncLogDialect } from "./sql-log";

export const createPgSyncLogSchema = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS sync_log (
      seq BIGSERIAL PRIMARY KEY,
      entity TEXT NOT NULL,
      entity_id TEXT NOT NULL,
      scope TEXT,
      op TEXT NOT NULL CHECK (op IN ('upsert', 'delete')),
      owner_id TEXT,
      payload_json TEXT,
      ack_mutation_id TEXT,
      at BIGINT NOT NULL
    )
  `;
  yield* sql`CREATE INDEX IF NOT EXISTS sync_log_entity_idx ON sync_log (entity, entity_id, seq)`;
  yield* sql`CREATE INDEX IF NOT EXISTS sync_log_scope_seq_idx ON sync_log (scope, seq)`;
  yield* sql`CREATE INDEX IF NOT EXISTS sync_log_at_idx ON sync_log (at)`;
  yield* sql`
    CREATE TABLE IF NOT EXISTS sync_log_meta (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      floor_seq BIGINT NOT NULL DEFAULT 0,
      last_seq BIGINT NOT NULL DEFAULT 0
    )
  `;
  yield* sql`
    INSERT INTO sync_log_meta (id, floor_seq, last_seq) VALUES (1, 0, 0)
    ON CONFLICT DO NOTHING
  `;
});

export const pgSyncLogDialect: SyncLogDialect = {
  createSchema: createPgSyncLogSchema,
  nullSafeEquals: (sql, left, right) =>
    sql`${sql.literal(left)} IS NOT DISTINCT FROM ${sql.literal(right)}`,
  raiseTo: (sql, column, value) => sql`GREATEST(${sql.literal(column)}, ${value})`,
  serializeAppends: Effect.flatMap(
    SqlClient.SqlClient,
    (sql) => sql`SELECT last_seq FROM sync_log_meta WHERE id = 1 FOR UPDATE`,
  ).pipe(Effect.asVoid),
};

export const makePgSyncLog = (options: SyncLogOptions = {}) =>
  makeSqlSyncLog(pgSyncLogDialect, options);

export const pgSyncLogLayer = (options: SyncLogOptions = {}) =>
  Layer.effect(SyncLog, makePgSyncLog(options));
