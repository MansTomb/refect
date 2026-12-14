import { Clock, Context, Deferred, Effect, Layer, PubSub, Queue, Stream } from "effect";
import {
  SyncSeq,
  syncSeqZero,
  type EntityKind,
  type MutationEnvelope,
  type MutationId,
  type MutationOutcome,
  type ResetReason,
  type ScopeId,
  type ScopePrefetchResult,
  type SyncBootstrap,
  type SyncDelta,
  type SyncPacket,
  type SyncRecord,
  type SyncScope,
  type SyncStreamId,
} from "../protocol";
import { SyncTransportError, recordKey } from "./model";
import {
  SyncTransport,
  type Interface as TransportInterface,
  type StreamOptions,
} from "./transport";

export interface ServerMutation {
  readonly envelope: MutationEnvelope;
  readonly respond: (outcome: MutationOutcome) => Effect.Effect<void>;
  readonly fail: (message: string) => Effect.Effect<void>;
}

export type MutationHandler = (
  envelope: MutationEnvelope,
) => Effect.Effect<MutationOutcome, SyncTransportError>;

export interface RecordInput {
  readonly entity: EntityKind;
  readonly id: string;
  readonly scope: SyncScope;
  readonly value: unknown;
}

export interface Interface {
  readonly transport: TransportInterface;
  readonly seed: (records: ReadonlyArray<RecordInput>) => Effect.Effect<SyncSeq>;
  readonly upsert: (
    record: RecordInput,
    options?: { readonly ackMutationId?: MutationId },
  ) => Effect.Effect<SyncDelta>;
  readonly remove: (
    entity: EntityKind,
    id: string,
    options?: { readonly ackMutationId?: MutationId },
  ) => Effect.Effect<SyncDelta>;
  readonly send: (packet: SyncPacket) => Effect.Effect<void>;
  readonly reset: (
    reason: ResetReason,
    records: ReadonlyArray<RecordInput>,
  ) => Effect.Effect<SyncBootstrap>;
  readonly disconnect: Effect.Effect<void>;
  readonly setOnline: (online: boolean) => Effect.Effect<void>;
  readonly handleMutations: (handler: MutationHandler) => Effect.Effect<void>;
  readonly holdMutations: Effect.Effect<void>;
  readonly nextMutation: Effect.Effect<ServerMutation>;
  readonly received: Effect.Effect<ReadonlyArray<MutationEnvelope>>;
  readonly openStreams: Effect.Effect<number>;
  readonly streamRequests: Effect.Effect<ReadonlyArray<SyncSeq>>;
  readonly subscribedScopes: Effect.Effect<ReadonlySet<ScopeId>>;
  readonly syncSeq: Effect.Effect<SyncSeq>;
}

type MutationMode =
  | { readonly _tag: "Handler"; readonly handler: MutationHandler }
  | { readonly _tag: "Held" };

interface ActiveStream {
  readonly scopes: Set<ScopeId>;
  readonly commands: Queue.Queue<SyncPacket>;
}

const isTier0Record = (record: { readonly entity: string; readonly scope: SyncScope }) =>
  record.scope === null || record.entity === "project_summary";

export const makeMemorySyncServer = Effect.fnUntraced(function* () {
  const records = new Map<string, SyncRecord>();
  const log: Array<SyncDelta> = [];
  let seq: SyncSeq = syncSeqZero;
  let floorSeq: SyncSeq = syncSeqZero;
  let online = true;
  let openStreams = 0;
  const streamRequests: Array<SyncSeq> = [];
  const activeStreams = new Map<SyncStreamId, ActiveStream>();
  const received: Array<MutationEnvelope> = [];
  const kills = new Set<Deferred.Deferred<never, SyncTransportError>>();
  const live = yield* PubSub.unbounded<SyncPacket>();
  const held = yield* Queue.unbounded<ServerMutation>();
  let mode: MutationMode = {
    _tag: "Handler",
    handler: (envelope) =>
      Effect.succeed({ _tag: "Applied", mutationId: envelope.mutationId, syncSeq: seq }),
  };

  const nextSeq = () => {
    seq = SyncSeq.make(seq + 1);
    return seq;
  };

  const offlineError = new SyncTransportError({ reason: "offline", message: "Server offline" });

  const snapshotFor = (items: ReadonlyArray<SyncRecord>) =>
    Effect.map(Clock.currentTimeMillis, (serverTime): SyncBootstrap => ({
      syncSeq: seq,
      schemaVersion: 1,
      records: items,
      serverTime,
    }));

  const snapshot = Effect.suspend(() => snapshotFor(Array.from(records.values())));

  const catchupForScope = (scope: ScopeId, sinceSeq: SyncSeq): ScopePrefetchResult => {
    if (sinceSeq > syncSeqZero && sinceSeq >= floorSeq && sinceSeq <= seq) {
      const deltas = log.filter((delta) => delta.scope === scope && delta.seq > sinceSeq);
      return { _tag: "ScopeDeltas", scope, sinceSeq, deltas, syncSeq: seq };
    }
    const scopedRecords = Array.from(records.values()).filter((record) => record.scope === scope);
    return { _tag: "ScopeHydrate", scope, records: scopedRecords, syncSeq: seq };
  };

  const recordDelta = Effect.fnUntraced(function* (
    input: RecordInput,
    op: "upsert" | "delete",
    ackMutationId: MutationId | undefined,
  ) {
    const at = yield* Clock.currentTimeMillis;
    const delta: SyncDelta = {
      seq: nextSeq(),
      entity: input.entity,
      id: input.id,
      scope: input.scope,
      op,
      value: op === "delete" ? null : input.value,
      ackMutationId: ackMutationId ?? null,
      at,
    };
    const key = recordKey(input);
    if (op === "delete") records.delete(key);
    else records.set(key, { ...input, updatedAt: at });
    log.push(delta);
    yield* PubSub.publish(live, { _tag: "Delta", delta });
    return delta;
  });

  const killStreams = Effect.gen(function* () {
    const error = new SyncTransportError({ reason: "disconnected", message: "Server dropped" });
    for (const kill of kills) yield* Deferred.fail(kill, error);
    kills.clear();
  });

  const transport: TransportInterface = {
    stream: (sinceSeq, options?: StreamOptions) =>
      Stream.unwrap(
        Effect.gen(function* () {
          if (!online) return yield* Effect.fail(offlineError);
          const initialActiveScopes = options?.activeScopes ?? [];
          const streamScopes = new Set<ScopeId>(initialActiveScopes.map((cursor) => cursor.scope));
          const commands = yield* Queue.unbounded<SyncPacket>();

          streamRequests.push(sinceSeq);
          const subscription = yield* PubSub.subscribe(live);
          const kill = yield* Deferred.make<never, SyncTransportError>();
          kills.add(kill);
          openStreams += 1;
          if (options?.streamId !== undefined) {
            activeStreams.set(options.streamId, { scopes: streamScopes, commands });
          }
          yield* Effect.addFinalizer(() =>
            Effect.sync(() => {
              openStreams -= 1;
              kills.delete(kill);
              if (options?.streamId !== undefined) activeStreams.delete(options.streamId);
            }),
          );
          const initialPackets: Array<SyncPacket> = [];
          if (sinceSeq === syncSeqZero || sinceSeq < floorSeq) {
            const tier0 = Array.from(records.values()).filter(isTier0Record);
            const snap = yield* snapshotFor(tier0);
            initialPackets.push(
              sinceSeq === syncSeqZero
                ? { _tag: "Bootstrap", snapshot: snap }
                : { _tag: "Reset", reason: "compacted", snapshot: snap },
            );
          } else {
            const deltas = log.filter(
              (delta) =>
                delta.seq > sinceSeq &&
                (isTier0Record(delta) || (delta.scope !== null && streamScopes.has(delta.scope))),
            );
            initialPackets.push({
              _tag: "DeltaBatch",
              deltas,
              syncSeq: seq,
            });
          }
          for (const cursor of initialActiveScopes) {
            initialPackets.push(catchupForScope(cursor.scope, cursor.sinceSeq));
          }
          const livePackets = Stream.fromSubscription(subscription).pipe(
            Stream.filter((packet) => {
              if (packet._tag === "Delta") {
                return (
                  isTier0Record(packet.delta) ||
                  (packet.delta.scope !== null && streamScopes.has(packet.delta.scope))
                );
              }
              return true;
            }),
          );
          const mergedLive =
            options?.streamId !== undefined
              ? Stream.merge(livePackets, Stream.fromQueue(commands))
              : livePackets;
          return Stream.concat(Stream.fromIterable(initialPackets), mergedLive).pipe(
            Stream.interruptWhen(Deferred.await(kill)),
          );
        }),
      ),
    mutate: (envelope) =>
      Effect.gen(function* () {
        if (!online) return yield* Effect.fail(offlineError);
        received.push(envelope);
        if (mode._tag === "Handler") return yield* mode.handler(envelope);
        const reply = yield* Deferred.make<MutationOutcome, SyncTransportError>();
        yield* Queue.offer(held, {
          envelope,
          respond: (outcome) => Deferred.succeed(reply, outcome).pipe(Effect.asVoid),
          fail: (message) =>
            Deferred.fail(reply, new SyncTransportError({ reason: "disconnected", message })).pipe(
              Effect.asVoid,
            ),
        });
        return yield* Deferred.await(reply);
      }),
    subscribeScope: (streamId, scope, sinceSeq) =>
      Effect.gen(function* () {
        if (!online) return yield* Effect.fail(offlineError);
        const active = activeStreams.get(streamId);
        if (active === undefined) return;
        active.scopes.add(scope);
        yield* Queue.offer(active.commands, catchupForScope(scope, sinceSeq));
      }),
    unsubscribeScope: (streamId, scope) =>
      Effect.gen(function* () {
        if (!online) return yield* Effect.fail(offlineError);
        activeStreams.get(streamId)?.scopes.delete(scope);
      }),
    prefetchScope: (scope, sinceSeq) =>
      Effect.gen(function* () {
        if (!online) return yield* Effect.fail(offlineError);
        return catchupForScope(scope, sinceSeq);
      }),
  };

  return MemorySyncServer.of({
    transport,
    seed: (inputs) =>
      Effect.gen(function* () {
        const at = yield* Clock.currentTimeMillis;
        for (const input of inputs) records.set(recordKey(input), { ...input, updatedAt: at });
        floorSeq = nextSeq();
        log.length = 0;
        return seq;
      }),
    upsert: (input, options) => recordDelta(input, "upsert", options?.ackMutationId),
    remove: (entity, id, options) => {
      const known = records.get(recordKey({ entity, id }));
      return recordDelta(
        { entity, id, scope: known?.scope ?? null, value: null },
        "delete",
        options?.ackMutationId,
      );
    },
    send: (packet) => PubSub.publish(live, packet).pipe(Effect.asVoid),
    reset: (reason, inputs) =>
      Effect.gen(function* () {
        const at = yield* Clock.currentTimeMillis;
        records.clear();
        for (const input of inputs) records.set(recordKey(input), { ...input, updatedAt: at });
        floorSeq = nextSeq();
        log.length = 0;
        const current = yield* snapshot;
        yield* PubSub.publish(live, { _tag: "Reset", reason, snapshot: current });
        return current;
      }),
    disconnect: killStreams,
    setOnline: (next) =>
      Effect.gen(function* () {
        online = next;
        if (!next) yield* killStreams;
      }),
    handleMutations: (handler) =>
      Effect.sync(() => {
        mode = { _tag: "Handler", handler };
      }),
    holdMutations: Effect.sync(() => {
      mode = { _tag: "Held" };
    }),
    nextMutation: Queue.take(held),
    received: Effect.sync(() => [...received]),
    openStreams: Effect.sync(() => openStreams),
    streamRequests: Effect.sync(() => [...streamRequests]),
    subscribedScopes: Effect.sync(() => {
      const union = new Set<ScopeId>();
      for (const stream of activeStreams.values()) {
        for (const scope of stream.scopes) union.add(scope);
      }
      return union as ReadonlySet<ScopeId>;
    }),
    syncSeq: Effect.sync(() => seq),
  });
});

export const layer: Layer.Layer<MemorySyncServer | SyncTransport> = Layer.effectContext(
  Effect.gen(function* () {
    const server = yield* makeMemorySyncServer();
    return Context.make(MemorySyncServer, server).pipe(
      Context.add(SyncTransport, SyncTransport.of(server.transport)),
    );
  }),
);

export const transportLayer = (server: Interface): Layer.Layer<SyncTransport> =>
  Layer.succeed(SyncTransport, SyncTransport.of(server.transport));

export class MemorySyncServer extends Context.Service<MemorySyncServer, Interface>()(
  "refect/client/MemorySyncServer",
) {
  static readonly layer = layer;
  static readonly make = makeMemorySyncServer;
  static readonly transportLayer = transportLayer;
}
