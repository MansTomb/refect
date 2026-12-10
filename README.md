# refect

Local-first sync engine on Effect v4: an outbox client with pluggable storage drivers, and a SQL change log with SQLite and PostgreSQL adapters.

> This repository is built primarily for personal projects. If you want to use or adapt it for your own needs, forking is the fastest path. Issues and pull requests are welcome, though reviews and responses may be slow.

## Install

```json
{
  "dependencies": {
    "refect": "github:MansTomb/refect#v0.1.0"
  }
}
```

## Entrypoints

- `refect/protocol` — wire schemas (scopes, sequence numbers, deltas, packets)
- `refect/client` — `SyncClient`, `SyncStore`, `MutationOutbox`, `SyncStorage`, `StorageDriver`, `memoryStorage`, `indexedDbStorage`, `MultiTab`
- `refect/client/headless` — `refect/client` without IndexedDB and tab coordination
- `refect/server` — dialect-agnostic `SyncLog` contract, `SyncHub`, `makeSyncHub`, `VisibilityPolicy`
- `refect/server/sqlite` — SQLite `SyncLog` adapter
- `refect/server/pg` — PostgreSQL `SyncLog` adapter
- `refect/assets` / `refect/assets/node` — bounded asset cache and filesystem CAS backend

Architecture rules, adapter contracts, and test commands are in [AGENTS.md](AGENTS.md).
