import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PgClient } from "@effect/sql-pg";
import { SqliteClient } from "@effect/sql-sqlite-bun";
import { Effect, Layer, Redacted } from "effect";
import { SqlClient } from "effect/sql";
import type { SyncLog, SyncLogOptions } from "../src/server";
import { pgSyncLogLayer } from "../src/server/pg";
import { sqliteSyncLogLayer } from "../src/server/sqlite";

export type SyncLogStack = Layer.Layer<SyncLog | SqlClient.SqlClient>;

export interface SyncLogDatabase {
  readonly open: (options?: SyncLogOptions) => SyncLogStack;
  readonly close: () => void;
}

export interface SyncLogBackend {
  readonly name: string;
  readonly layer: (options?: SyncLogOptions) => SyncLogStack;
  readonly database: () => SyncLogDatabase;
}

const stack = <E>(
  database: Layer.Layer<SqlClient.SqlClient, E>,
  log: (options: SyncLogOptions) => Layer.Layer<SyncLog, never, SqlClient.SqlClient>,
  options: SyncLogOptions,
): SyncLogStack => {
  const sql = Layer.orDie(database);
  return Layer.merge(sql, log(options).pipe(Layer.provide(sql)));
};

const sqliteBackend: SyncLogBackend = {
  name: "sqlite",
  layer: (options = {}) =>
    stack(SqliteClient.layer({ filename: ":memory:" }), sqliteSyncLogLayer, options),
  database: () => {
    const dir = mkdtempSync(join(tmpdir(), "refect-sync-log-"));
    const filename = join(dir, "sync.sqlite");
    return {
      open: (options = {}) => stack(SqliteClient.layer({ filename }), sqliteSyncLogLayer, options),
      close: () => rmSync(dir, { recursive: true, force: true }),
    };
  },
};

let schemaCounter = 0;

const pgDatabase = (url: string, schema: string) =>
  Layer.effectDiscard(
    Effect.flatMap(SqlClient.SqlClient, (sql) => sql`CREATE SCHEMA IF NOT EXISTS ${sql(schema)}`),
  ).pipe(
    Layer.provideMerge(
      PgClient.layer({
        url: Redacted.make(url),
        startupParameters: { search_path: schema },
      }),
    ),
  );

const freshSchema = () => {
  schemaCounter += 1;
  return `refect_test_${process.pid}_${Date.now()}_${schemaCounter}`;
};

const pgBackend = (url: string): SyncLogBackend => {
  return {
    name: "postgres",
    layer: (options = {}) => stack(pgDatabase(url, freshSchema()), pgSyncLogLayer, options),
    database: () => {
      const schema = freshSchema();
      return {
        open: (options = {}) => stack(pgDatabase(url, schema), pgSyncLogLayer, options),
        close: () => undefined,
      };
    },
  };
};

const pgUrl = process.env["REFECT_TEST_PG_URL"];

export const syncLogBackends: ReadonlyArray<SyncLogBackend> =
  pgUrl === undefined || pgUrl === "" ? [sqliteBackend] : [sqliteBackend, pgBackend(pgUrl)];
