import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql";
import { SyncLog, type SyncLogOptions } from "./log";
import { makeSqlSyncLog, type SyncLogDialect } from "./sql-log";

export const createSqliteSyncLogSchema = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS sync_log (
      seq INTEGER PRIMARY KEY AUTOINCREMENT,
      entity TEXT NOT NULL,
      entity_id TEXT NOT NULL,
      scope TEXT,
      op TEXT NOT NULL CHECK (op IN ('upsert', 'delete')),
      owner_id TEXT,
      payload_json TEXT,
      ack_mutation_id TEXT,
      at INTEGER NOT NULL
    )
  `;
  yield* sql`CREATE INDEX IF NOT EXISTS sync_log_entity_idx ON sync_log (entity, entity_id, seq)`;
  yield* sql`CREATE INDEX IF NOT EXISTS sync_log_scope_seq_idx ON sync_log (scope, seq)`;
  yield* sql`CREATE INDEX IF NOT EXISTS sync_log_at_idx ON sync_log (at)`;
  yield* sql`
    CREATE TABLE IF NOT EXISTS sync_log_meta (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      floor_seq INTEGER NOT NULL DEFAULT 0,
      last_seq INTEGER NOT NULL DEFAULT 0
    )
  `;
  yield* sql`INSERT OR IGNORE INTO sync_log_meta (id, floor_seq, last_seq) VALUES (1, 0, 0)`;
});

export const sqliteSyncLogDialect: SyncLogDialect = {
  createSchema: createSqliteSyncLogSchema,
  nullSafeEquals: (sql, left, right) => sql`${sql.literal(left)} IS ${sql.literal(right)}`,
  raiseTo: (sql, column, value) =>
    sql`CASE WHEN ${sql.literal(column)} > ${value} THEN ${sql.literal(column)} ELSE ${value} END`,
  serializeAppends: Effect.void,
};

export const makeSqliteSyncLog = (options: SyncLogOptions = {}) =>
  makeSqlSyncLog(sqliteSyncLogDialect, options);

export const sqliteSyncLogLayer = (options: SyncLogOptions = {}) =>
  Layer.effect(SyncLog, makeSqliteSyncLog(options));
