import { Effect, Metric, Option, PubSub, Queue, Schema, Stream } from "effect";
import { SqlClient } from "effect/sql";
import {
  ScopeId,
  syncSeqZero,
  type ScopeCursor,
  type ScopePrefetchResult,
  type SyncBootstrap,
  type SyncDelta,
  type SyncOp,
  type SyncPacket,
  type SyncRecord,
  type SyncSeq,
  type SyncStreamId,
} from "../protocol";
import { SyncLog, toSyncDelta, type SyncLogEntryInput, type SyncLogRow } from "./log";

export const scopeControlEntity = "__sync_scope";

export const syncActiveStreams = Metric.gauge("sync.streams.active", {
  description: "Active sync streams (count)",
});

export class SyncAccessRevoked extends Schema.TaggedError<SyncAccessRevoked>()(
  "SyncAccessRevoked",
  {
    viewerId: Schema.String,
    reason: Schema.String,
  },
) {}

export type VisibilityDecision =
  | "visible"
  | "hidden"
  | "evict"
  | { readonly _tag: "Replace"; readonly value: unknown; readonly scope?: ScopeId | undefined };

export interface SyncStreamOptions {
  readonly streamId?: SyncStreamId | undefined;
  readonly activeScopes?: ReadonlyArray<ScopeCursor> | undefined;
}

export interface VisibilityPolicy<Viewer, E = never> {
  readonly viewerId: (viewer: Viewer) => string;
  readonly canSee: (viewer: Viewer, row: SyncLogRow) => Effect.Effect<VisibilityDecision, E>;
  readonly canAccessScope?: (viewer: Viewer, scope: ScopeId) => Effect.Effect<boolean, E>;
  readonly tierOfRow?: (row: SyncLogRow) => 0 | 1;
  readonly bootstrap: (viewer: Viewer, syncSeq: SyncSeq) => Effect.Effect<SyncBootstrap, E>;
  readonly hydrateScope: (
    viewer: Viewer,
    scope: ScopeId,
  ) => Effect.Effect<ReadonlyArray<SyncRecord>, E>;
}

interface RevocationSignal {
  readonly viewerId: string;
  readonly reason: string;
}

interface ScopeCatchupCommand {
  readonly _tag: "ScopeCatchup";
  readonly scope: ScopeId;
  readonly catchup: ScopePrefetchResult;
  readonly buffer: Array<SyncLogRow>;
}

type LiveSignal = { readonly _tag: "Head" } | ScopeCatchupCommand;

interface ActiveStreamHandle {
  readonly viewerId: string;
  readonly activeScopes: Set<ScopeId>;
  readonly revokedScopes: Set<ScopeId>;
  readonly pendingScopes: Map<ScopeId, Array<SyncLogRow>>;
  readonly commands: Queue.Queue<ScopeCatchupCommand>;
}

export interface SyncHubInstance<Viewer, E = never> {
  readonly withTransaction: <A, TE>(
    run: (
      record: (
        entries: ReadonlyArray<SyncLogEntryInput>,
      ) => Effect.Effect<ReadonlyArray<SyncLogRow>>,
    ) => Effect.Effect<A, TE>,
  ) => Effect.Effect<A, TE>;
  readonly revokeViewer: (viewerId: string, reason?: string) => Effect.Effect<void>;
  readonly grantScope: (viewerId: string, scope: ScopeId) => Effect.Effect<void>;
  readonly revokeScope: (viewerId: string, scope: ScopeId) => Effect.Effect<void>;
  readonly subscribeScope: (
    viewer: Viewer,
    streamId: SyncStreamId,
    scope: ScopeId,
    sinceSeq: SyncSeq,
  ) => Effect.Effect<void, E>;
  readonly unsubscribeScope: (
    viewer: Viewer,
    streamId: SyncStreamId,
    scope: ScopeId,
  ) => Effect.Effect<void>;
  readonly prefetchScope: (
    viewer: Viewer,
    scope: ScopeId,
    sinceSeq: SyncSeq,
  ) => Effect.Effect<ScopePrefetchResult, E>;
  readonly streamFor: (
    viewer: Viewer,
    sinceSeq: SyncSeq,
    options?: SyncStreamOptions,
  ) => Stream.Stream<SyncPacket, SyncAccessRevoked | E>;
}

const decodeScopeOption = Schema.decodeUnknownOption(ScopeId);

const decodeScopeControl = (raw: string) =>
  decodeScopeOption(raw.includes(":") ? raw : `repo:${raw}`);

const deltaFromDecision = (row: SyncLogRow, decision: VisibilityDecision): SyncDelta | null => {
  if (decision === "visible") return toSyncDelta(row);
  if (decision === "evict") return toSyncDelta(row, "delete");
  if (typeof decision === "object" && decision._tag === "Replace") {
    return toSyncDelta({
      ...row,
      value: decision.value,
      ...(decision.scope === undefined ? {} : { scope: decision.scope }),
    });
  }
  return null;
};

const boundCatchup = (catchup: ScopePrefetchResult, untilSeq: SyncSeq): ScopePrefetchResult =>
  catchup._tag === "ScopeDeltas" && catchup.syncSeq > untilSeq
    ? {
        ...catchup,
        deltas: catchup.deltas.filter((delta) => delta.seq <= untilSeq),
        syncSeq: untilSeq,
      }
    : catchup;

export const makeSyncHub = <Viewer, E = never>(policy: VisibilityPolicy<Viewer, E>) =>
  Effect.gen(function* () {
    const log = yield* SyncLog;
    const sql = yield* SqlClient.SqlClient;
    const revocations = yield* PubSub.unbounded<RevocationSignal>();
    const streams = new Map<SyncStreamId, ActiveStreamHandle>();
    const tierOfRow =
      policy.tierOfRow ?? ((row: SyncLogRow): 0 | 1 => (row.scope === null ? 0 : 1));

    const withTransaction = <A, TE>(
      run: (
        record: (
          entries: ReadonlyArray<SyncLogEntryInput>,
        ) => Effect.Effect<ReadonlyArray<SyncLogRow>>,
      ) => Effect.Effect<A, TE>,
    ): Effect.Effect<A, TE> =>
      sql
        .withTransaction(run(log.append))
        .pipe(Effect.catchTag("SqlError", (error) => Effect.die(error)));

    const revokeViewer = (viewerId: string, reason = "revoked") =>
      PubSub.publish(revocations, { viewerId, reason }).pipe(Effect.asVoid);

    const appendScopeControl = (viewerId: string, scope: ScopeId, op: SyncOp) =>
      log
        .append([
          {
            entity: scopeControlEntity,
            id: scope,
            scope: null,
            op,
            ownerId: viewerId,
            value: op === "upsert" ? { scope } : null,
          },
        ])
        .pipe(Effect.asVoid);

    const grantScope = (viewerId: string, scope: ScopeId) =>
      appendScopeControl(viewerId, scope, "upsert");

    const revokeScope = (viewerId: string, scope: ScopeId) =>
      appendScopeControl(viewerId, scope, "delete");

    const loadScopeCatchup = (
      viewer: Viewer,
      scope: ScopeId,
      sinceSeq: SyncSeq,
    ): Effect.Effect<ScopePrefetchResult, E> =>
      Effect.gen(function* () {
        if (policy.canAccessScope !== undefined) {
          const allowed = yield* policy.canAccessScope(viewer, scope);
          if (!allowed) {
            return {
              _tag: "ScopeDeltas",
              scope,
              deltas: [],
              syncSeq: syncSeqZero,
            } satisfies ScopePrefetchResult;
          }
        }
        if (sinceSeq > syncSeqZero) {
          const read = yield* log.readScopeSince(scope, sinceSeq);
          if (read._tag === "Rows") {
            const deltas: Array<SyncDelta> = [];
            for (const row of read.rows) {
              const delta = deltaFromDecision(row, yield* policy.canSee(viewer, row));
              if (delta !== null) deltas.push(delta);
            }
            return {
              _tag: "ScopeDeltas",
              scope,
              sinceSeq,
              deltas,
              syncSeq: read.lastSeq,
            } satisfies ScopePrefetchResult;
          }
        }
        const syncSeq = yield* log.currentSeq;
        const records = yield* policy.hydrateScope(viewer, scope);
        return {
          _tag: "ScopeHydrate",
          scope,
          records,
          syncSeq,
        } satisfies ScopePrefetchResult;
      });

    const hydrateAuthorizedScope = (
      viewer: Viewer,
      scope: ScopeId,
    ): Effect.Effect<Option.Option<SyncPacket>, E> =>
      Effect.gen(function* () {
        if (policy.canAccessScope !== undefined) {
          const allowed = yield* policy.canAccessScope(viewer, scope);
          if (!allowed) return Option.none();
        }
        const syncSeq = yield* log.currentSeq;
        const records = yield* policy.hydrateScope(viewer, scope);
        return Option.some<SyncPacket>({
          _tag: "ScopeHydrate",
          scope,
          records,
          syncSeq,
        });
      });

    const prefetchScope = (
      viewer: Viewer,
      scope: ScopeId,
      sinceSeq: SyncSeq,
    ): Effect.Effect<ScopePrefetchResult, E> => loadScopeCatchup(viewer, scope, sinceSeq);

    const subscribeScope = (
      viewer: Viewer,
      streamId: SyncStreamId,
      scope: ScopeId,
      sinceSeq: SyncSeq,
    ): Effect.Effect<void, E> =>
      Effect.gen(function* () {
        const handle = streams.get(streamId);
        if (handle === undefined || handle.viewerId !== policy.viewerId(viewer)) return;
        if (policy.canAccessScope !== undefined) {
          const allowed = yield* policy.canAccessScope(viewer, scope);
          if (!allowed) {
            handle.activeScopes.delete(scope);
            handle.pendingScopes.delete(scope);
            return;
          }
        }
        handle.revokedScopes.delete(scope);
        handle.activeScopes.add(scope);
        const buffer: Array<SyncLogRow> = [];
        handle.pendingScopes.set(scope, buffer);
        const catchup = yield* loadScopeCatchup(viewer, scope, sinceSeq);
        if (
          !handle.activeScopes.has(scope) ||
          handle.revokedScopes.has(scope) ||
          handle.pendingScopes.get(scope) !== buffer
        ) {
          return;
        }
        yield* Queue.offer(handle.commands, { _tag: "ScopeCatchup", scope, catchup, buffer });
      });

    const unsubscribeScope = (
      viewer: Viewer,
      streamId: SyncStreamId,
      scope: ScopeId,
    ): Effect.Effect<void> =>
      Effect.sync(() => {
        const handle = streams.get(streamId);
        if (handle === undefined || handle.viewerId !== policy.viewerId(viewer)) return;
        handle.activeScopes.delete(scope);
        handle.pendingScopes.delete(scope);
      });

    const processRows = (
      viewer: Viewer,
      viewerId: string,
      rows: ReadonlyArray<SyncLogRow>,
      revokedScopes: Set<ScopeId>,
      activeScopes: Set<ScopeId>,
      pendingScopes: Map<ScopeId, Array<SyncLogRow>>,
      alwaysBatch: boolean,
    ): Effect.Effect<ReadonlyArray<SyncPacket>, E> =>
      Effect.gen(function* () {
        const packets: Array<SyncPacket> = [];
        let pendingDeltas: Array<SyncDelta> = [];

        const flushDeltas = () => {
          const last = pendingDeltas[pendingDeltas.length - 1];
          if (last === undefined) return;
          if (alwaysBatch || pendingDeltas.length > 1) {
            packets.push({ _tag: "DeltaBatch", deltas: pendingDeltas, syncSeq: last.seq });
          } else {
            packets.push({ _tag: "Delta", delta: last });
          }
          pendingDeltas = [];
        };

        for (const row of rows) {
          if (row.entity === scopeControlEntity) {
            if (row.ownerId !== viewerId) continue;
            const decodedScope = decodeScopeControl(row.id);
            if (Option.isNone(decodedScope)) continue;
            const scope = decodedScope.value;
            flushDeltas();
            if (row.op === "delete") {
              revokedScopes.add(scope);
              pendingScopes.delete(scope);
              packets.push({ _tag: "ScopeEvict", scope, syncSeq: row.seq });
            } else {
              revokedScopes.delete(scope);
              if (
                policy.canAccessScope !== undefined &&
                !(yield* policy.canAccessScope(viewer, scope))
              ) {
                continue;
              }
              pendingScopes.delete(scope);
              const records = yield* policy.hydrateScope(viewer, scope);
              packets.push({ _tag: "ScopeHydrate", scope, records, syncSeq: row.seq });
            }
            continue;
          }

          if (row.scope !== null && revokedScopes.has(row.scope)) continue;
          if (row.scope !== null && tierOfRow(row) === 1) {
            const buffered = pendingScopes.get(row.scope);
            if (buffered !== undefined) {
              buffered.push(row);
              continue;
            }
            if (!activeScopes.has(row.scope)) continue;
          }
          const delta = deltaFromDecision(row, yield* policy.canSee(viewer, row));
          if (delta !== null) pendingDeltas.push(delta);
        }

        flushDeltas();
        return packets;
      });

    const streamFor = (
      viewer: Viewer,
      sinceSeq: SyncSeq,
      options?: SyncStreamOptions,
    ): Stream.Stream<SyncPacket, SyncAccessRevoked | E> =>
      Stream.unwrap(
        Effect.gen(function* () {
          const viewerId = policy.viewerId(viewer);
          yield* Effect.acquireRelease(Metric.modify(syncActiveStreams, 1), () =>
            Metric.modify(syncActiveStreams, -1),
          );
          const revoked = Stream.fromSubscription(yield* PubSub.subscribe(revocations)).pipe(
            Stream.filter((signal) => signal.viewerId === viewerId),
            Stream.take(1),
            Stream.flatMap((signal) => Stream.fail(new SyncAccessRevoked(signal))),
          );
          const revokedScopes = new Set<ScopeId>();
          const initialActiveScopes = options?.activeScopes ?? [];
          const activeScopes = new Set<ScopeId>(initialActiveScopes.map((cursor) => cursor.scope));
          const pendingScopes = new Map<ScopeId, Array<SyncLogRow>>();
          const commands = yield* Queue.unbounded<ScopeCatchupCommand>();
          if (options?.streamId !== undefined) {
            const streamId = options.streamId;
            const handle: ActiveStreamHandle = {
              viewerId,
              activeScopes,
              revokedScopes,
              pendingScopes,
              commands,
            };
            yield* Effect.acquireRelease(
              Effect.sync(() => {
                streams.set(streamId, handle);
              }),
              () =>
                Effect.sync(() => {
                  if (streams.get(streamId) === handle) streams.delete(streamId);
                }),
            );
          }

          let cursor = sinceSeq;

          const loadBootstrap = Effect.gen(function* () {
            const snapshot = yield* policy.bootstrap(viewer, yield* log.currentSeq);
            cursor = snapshot.syncSeq;
            revokedScopes.clear();
            pendingScopes.clear();
            return snapshot;
          });

          const hydrateActiveScopes = (): Stream.Stream<SyncPacket, E> =>
            Stream.fromIterable(Array.from(activeScopes)).pipe(
              Stream.mapEffect((scope) =>
                Effect.map(hydrateAuthorizedScope(viewer, scope), Option.toArray),
              ),
              Stream.flattenIterable,
            );

          const finishScopeCatchup = (
            command: ScopeCatchupCommand,
          ): Effect.Effect<ReadonlyArray<SyncPacket>, E> =>
            Effect.gen(function* () {
              if (
                !activeScopes.has(command.scope) ||
                revokedScopes.has(command.scope) ||
                pendingScopes.get(command.scope) !== command.buffer
              ) {
                return [];
              }
              pendingScopes.delete(command.scope);
              const catchup = boundCatchup(command.catchup, cursor);
              const trailing = command.buffer.filter((row) => row.seq > catchup.syncSeq);
              const trailingPackets =
                trailing.length === 0
                  ? []
                  : yield* processRows(
                      viewer,
                      viewerId,
                      trailing,
                      revokedScopes,
                      activeScopes,
                      pendingScopes,
                      false,
                    );
              return [catchup, ...trailingPackets];
            });

          const catchUp = (initial: boolean): Stream.Stream<SyncPacket, E> =>
            Stream.unwrap(
              Effect.gen(function* () {
                const startCursor = cursor;
                const behindScopes = new Set<ScopeId>();
                if (initial) {
                  for (const item of initialActiveScopes) {
                    if (item.sinceSeq === syncSeqZero || item.sinceSeq < startCursor) {
                      behindScopes.add(item.scope);
                      pendingScopes.set(item.scope, []);
                    }
                  }
                }
                const read = yield* log.readSince(cursor);
                if (read._tag === "Compacted") {
                  const snapshot = yield* loadBootstrap;
                  return Stream.concat(
                    Stream.succeed<SyncPacket>({
                      _tag: "Reset",
                      reason: "compacted",
                      snapshot,
                    }),
                    hydrateActiveScopes(),
                  );
                }
                const packets = yield* processRows(
                  viewer,
                  viewerId,
                  read.rows,
                  revokedScopes,
                  activeScopes,
                  pendingScopes,
                  initial,
                );
                if (read.lastSeq > cursor) cursor = read.lastSeq;
                const baseStream =
                  initial && packets.length === 0
                    ? Stream.succeed<SyncPacket>({
                        _tag: "DeltaBatch",
                        deltas: [],
                        syncSeq: read.lastSeq,
                      })
                    : Stream.fromIterable(packets);
                if (!initial || initialActiveScopes.length === 0) return baseStream;
                const initialScopeStream = Stream.fromIterable(initialActiveScopes).pipe(
                  Stream.mapEffect((item) =>
                    Effect.gen(function* () {
                      if (behindScopes.has(item.scope)) {
                        const buffer = pendingScopes.get(item.scope);
                        if (buffer === undefined || revokedScopes.has(item.scope)) {
                          pendingScopes.delete(item.scope);
                          return [] as ReadonlyArray<SyncPacket>;
                        }
                        const catchup = yield* loadScopeCatchup(viewer, item.scope, item.sinceSeq);
                        return yield* finishScopeCatchup({
                          _tag: "ScopeCatchup",
                          scope: item.scope,
                          catchup,
                          buffer,
                        });
                      }
                      if (revokedScopes.has(item.scope)) {
                        return [] as ReadonlyArray<SyncPacket>;
                      }
                      const effectiveSince = cursor > item.sinceSeq ? cursor : item.sinceSeq;
                      const catchup = yield* loadScopeCatchup(viewer, item.scope, effectiveSince);
                      return [boundCatchup(catchup, cursor)];
                    }),
                  ),
                  Stream.flattenIterable,
                );
                return Stream.concat(baseStream, initialScopeStream);
              }),
            );

          const initial: Stream.Stream<SyncPacket, E> =
            sinceSeq === syncSeqZero
              ? Stream.unwrap(
                  Effect.map(loadBootstrap, (snapshot) =>
                    Stream.concat(
                      Stream.succeed<SyncPacket>({ _tag: "Bootstrap", snapshot }),
                      Stream.fromIterable(initialActiveScopes).pipe(
                        Stream.mapEffect((item) =>
                          loadScopeCatchup(viewer, item.scope, item.sinceSeq),
                        ),
                      ),
                    ),
                  ),
                )
              : catchUp(true);

          const headSignals: Stream.Stream<LiveSignal> = log.head.pipe(
            Stream.filter((headSeq) => headSeq > cursor),
            Stream.map((): LiveSignal => ({ _tag: "Head" })),
          );

          const liveSignals: Stream.Stream<LiveSignal> =
            options?.streamId !== undefined
              ? Stream.merge(headSignals, Stream.fromQueue(commands))
              : headSignals;

          const live = liveSignals.pipe(
            Stream.flatMap((signal) =>
              signal._tag === "Head"
                ? catchUp(false)
                : Stream.unwrap(Effect.map(finishScopeCatchup(signal), Stream.fromIterable)),
            ),
          );

          return Stream.concat(initial, live).pipe(
            Stream.merge(revoked, { haltStrategy: "either" }),
          );
        }),
      );

    return {
      withTransaction,
      revokeViewer,
      grantScope,
      revokeScope,
      subscribeScope,
      unsubscribeScope,
      prefetchScope,
      streamFor,
    } satisfies SyncHubInstance<Viewer, E>;
  });
