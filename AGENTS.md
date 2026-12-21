# refect

refect is a local-first sync engine on Effect v4. Its client keeps every synced record in a local store, folds pending writes onto it, and sends those writes from an outbox in shared storage that one leading tab dispatches. Its server appends every change to a SQL change log and streams the rows each viewer may see.

## Entrypoints

| Import                   | Runs in                    | Holds                                                                                                                        |
| ------------------------ | -------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `refect/protocol`        | anywhere                   | Wire schemas: scopes, seqs, deltas, packets                                                                                  |
| `refect/client`          | browser, React Native, Bun | `SyncClient`, `SyncStore`, `MutationOutbox`, `SyncStorage`, `StorageDriver`, `memoryStorage`, `indexedDbStorage`, `MultiTab` |
| `refect/client/headless` | anywhere                   | `refect/client` without IndexedDB and tab coordination                                                                       |
| `refect/assets`          | browser                    | Bounded asset cache                                                                                                          |
| `refect/assets/node`     | Node, Bun                  | File-system content-addressed asset backend                                                                                  |
| `refect/server`          | Node, Bun                  | Dialect-agnostic `SyncLog` contract, `SyncHub`, `makeSyncHub`, `VisibilityPolicy`, `SyncAccessRevoked`, `toSyncDelta`        |
| `refect/server/sqlite`   | Node, Bun                  | `sqliteSyncLogLayer`, `makeSqliteSyncLog`, `createSqliteSyncLogSchema`                                                       |
| `refect/server/pg`       | Node, Bun                  | `pgSyncLogLayer`, `makePgSyncLog`, `createPgSyncLogSchema`                                                                   |

Browser-safe entrypoints (`protocol`, `client`, `client/headless`, `assets`) never import `node:*`, `bun:*`, server modules or Node-only adapters. `vp check` enforces it.

## Adapters

- A server adapter is a `SyncLogDialect` passed to `makeSqlSyncLog`. Both adapters share one SQL core (`src/server/sql-log.ts`) and the same tables (`sync_log`, `sync_log_meta`). Keep the contract identical: a change to the core runs against both dialects in `test/sync-log-backends.ts`.
- PostgreSQL serializes appends on the `sync_log_meta` row, so seqs commit in order and a reader never skips a row that commits later with a lower seq.
- A client storage adapter implements `StorageDriver` and is wrapped with `makeSyncStorage`. `memoryDriver` and `indexedDbStorage` are the references. A driver stores records, the `IndexEntry` index, `SyncMeta` and the outbox, and applies each `DriverWrite` atomically.
- `storagePrefix` (default `"refect"`) names client databases: `<prefix>:<appNamespace>:<userId>:v<schemaVersion>`. Changing it on an existing app abandons its caches.

## Rules for features on the engine

1. **Screens read synced data from the store.** A screen reads records through `SyncClient.entity` / `collection`, which already show pending writes. A live stream carries only ephemeral state such as presence, cursors or progress.
2. **A sync mutation only writes and answers within the budget.** The server handler records the intent in its database writes and answers within `mutationBudget`. Slow work runs in a background step that reports back as ordinary record changes and resumes from durable state after a restart.
3. **Mutations declare their causality.** A definition names the records it `creates`, the records it `dependsOn`, and `after: "scope"` when it must follow earlier writes in its scope. Declared writes run in their own lanes; a rejected creation withdraws its dependents with one rejection.
4. **Older history comes from cold reads overlaid by the engine.** A cold read is shown through `overlayCollection`, so pending writes appear on it and stay until the source shows them.

## Changing the tab protocol

Tabs of one build share a leader. When the coordination messages or the outbox row format change, bump `tabProtocol` in `src/client/model.ts`. The bump puts tabs of the new build under their own leader. Builds of every protocol read the same outbox, so each build must read older rows and send them, and must neither send nor rewrite rows from a newer protocol. A change that older builds cannot read safely needs an IndexedDB version bump. Bumping `databaseVersion` or the app's schema version deletes the old database, including writes not yet sent, so bump only when older rows truly cannot be read.

Pending marks come from `pendingIds` / `entitySyncState`, the slow notice from `SyncStatus.outbox`, and a rejection's notice from the outbox's settled handle, once per rejection.

## Checks

- `bun run check` runs `tsrs --noEmit`, `vp check` and the test suite on SQLite.
- `bun run test:pg` starts `agent-test-refect-pg` from `postgres:17-alpine`, runs the suite on SQLite and PostgreSQL, and removes the container. Set `REFECT_TEST_PG_URL` to use an existing server instead.
- `bun run formal` model-checks the shared outbox (`test/formal/outbox.tla.ts`, the production plan functions) with tla-ts; run it after changing `src/client/outbox-plan.ts`. It needs Node and is not part of `check`.
- Consumers pin a tag: `"refect": "github:MansTomb/refect#v0.1.0"`. Bump `version` in `package.json` and tag every release.
