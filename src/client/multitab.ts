import {
  Context,
  Deferred,
  Duration,
  Effect,
  Exit,
  FiberMap,
  FiberSet,
  Layer,
  Option,
  PubSub,
  Queue,
  Schedule,
  Schema,
  Scope,
  Semaphore,
  Stream,
  SubscriptionRef,
} from "effect";
import {
  MutationId,
  ScopeCursor,
  ScopeId,
  ScopePrefetchResult,
  SyncPacket,
  SyncSeq,
  SyncStreamId,
  syncSeqZero,
  type ClientId,
} from "../protocol";
import { DispatchPhase, SyncTransportError, randomUuid, tabProtocol } from "./model";
import { cappedExponential } from "./outbox";
import {
  PeerChannel,
  SyncTransport,
  makeScopeRecovery,
  type Interface as TransportInterface,
  type OutboxEvent,
  type PeerChannelInterface,
  type PeerEvent,
  type StreamOptions,
} from "./transport";

const TabId = Schema.String;

const OutboxMessage = Schema.TaggedUnion({
  Changed: {},
  Phase: { mutationId: MutationId, phase: DispatchPhase },
});

const TransportFailureReason = Schema.Literals([
  "offline",
  "disconnected",
  "hub-changed",
  "protocol",
  "timeout",
]);

const PrefetchReply = Schema.TaggedUnion({
  Result: { result: ScopePrefetchResult },
  Failed: { reason: TransportFailureReason, message: Schema.String },
});

export const TabMessage = Schema.TaggedUnion({
  Subscribe: {
    tabId: TabId,
    subscriptionId: Schema.String,
    sinceSeq: SyncSeq,
    activeScopes: Schema.optionalKey(Schema.Array(ScopeCursor)),
  },
  ScopeAcquire: {
    tabId: TabId,
    scope: ScopeId,
    sinceSeq: SyncSeq,
  },
  ScopeRelease: {
    tabId: TabId,
    scope: ScopeId,
  },
  PrefetchScope: {
    tabId: TabId,
    requestId: Schema.String,
    scope: ScopeId,
    sinceSeq: SyncSeq,
  },
  PrefetchResult: {
    hubId: Schema.String,
    tabId: TabId,
    requestId: Schema.String,
    result: PrefetchReply,
  },
  TabGone: {
    tabId: TabId,
  },
  Outbox: { tabId: TabId, event: OutboxMessage },
  HubUp: { hubId: Schema.String },
  UpstreamDown: { hubId: Schema.String },
  Packet: { hubId: Schema.String, packet: SyncPacket },
  Catchup: {
    hubId: Schema.String,
    tabId: TabId,
    subscriptionId: Schema.String,
    packets: Schema.Array(SyncPacket),
  },
  CatchupFailed: {
    hubId: Schema.String,
    tabId: TabId,
    subscriptionId: Schema.String,
    message: Schema.String,
  },
  SignOut: { tabId: TabId },
});
export type TabMessage = typeof TabMessage.Type;

const decodeTabMessage = Schema.decodeUnknownOption(TabMessage);

export interface MessageLike {
  readonly data: unknown;
}

const publishDecoded = (inbox: PubSub.PubSub<TabMessage>, event: MessageLike) => {
  const decoded = decodeTabMessage(event.data);
  if (Option.isSome(decoded)) PubSub.publishUnsafe(inbox, decoded.value);
};

export interface TabBus {
  readonly post: (message: TabMessage) => Effect.Effect<void>;
  readonly messages: Effect.Effect<PubSub.Subscription<TabMessage>, never, Scope.Scope>;
}

export interface LeaderElection {
  readonly runAsLeader: <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;
  readonly attend: (clientId: ClientId) => Effect.Effect<never>;
  readonly isPresent: (clientId: ClientId) => Effect.Effect<boolean>;
}

export const packetSeq = (packet: SyncPacket): SyncSeq => {
  switch (packet._tag) {
    case "Bootstrap":
    case "Reset":
      return packet.snapshot.syncSeq;
    case "Delta":
      return packet.delta.seq;
    default:
      return packet.syncSeq;
  }
};

const busFromHub = (
  hub: PubSub.PubSub<TabMessage>,
  post: (message: TabMessage) => void,
): TabBus => ({
  post: (message) => Effect.sync(() => post(message)),
  messages: PubSub.subscribe(hub),
});

export const makeMemoryBusNetwork = Effect.fnUntraced(function* () {
  const wire = yield* PubSub.unbounded<{ readonly from: number; readonly message: TabMessage }>();
  let members = 0;
  const join = Effect.gen(function* () {
    members += 1;
    const self = members;
    const inbox = yield* PubSub.unbounded<TabMessage>();
    const subscription = yield* PubSub.subscribe(wire);
    yield* Effect.forkScoped(
      Effect.forever(
        PubSub.take(subscription).pipe(
          Effect.flatMap((envelope) =>
            envelope.from === self ? Effect.void : PubSub.publish(inbox, envelope.message),
          ),
        ),
      ),
    );
    return busFromHub(inbox, (message) => {
      PubSub.publishUnsafe(wire, { from: self, message });
    });
  });
  return { join };
});

export const makeMemoryLeaderElection = Effect.fnUntraced(function* () {
  const lock = yield* Semaphore.make(1);
  const attending = new Map<ClientId, number>();
  const count = (clientId: ClientId, delta: number) =>
    Effect.sync(() => {
      const next = (attending.get(clientId) ?? 0) + delta;
      if (next > 0) attending.set(clientId, next);
      else attending.delete(clientId);
    });
  const election: LeaderElection = {
    runAsLeader: (effect) => lock.withPermits(1)(effect),
    attend: (clientId) =>
      Effect.acquireUseRelease(
        count(clientId, 1),
        () => Effect.never,
        () => count(clientId, -1),
      ),
    isPresent: (clientId) => Effect.sync(() => attending.has(clientId)),
  };
  return election;
});

export const withLoopback = Effect.fnUntraced(function* (bus: TabBus) {
  const local = yield* PubSub.unbounded<TabMessage>();
  const remote = yield* bus.messages;
  yield* Effect.forkScoped(
    Effect.forever(
      PubSub.take(remote).pipe(Effect.flatMap((message) => PubSub.publish(local, message))),
    ),
  );
  const looped: TabBus = {
    post: (message) =>
      bus.post(message).pipe(Effect.andThen(PubSub.publish(local, message)), Effect.asVoid),
    messages: PubSub.subscribe(local),
  };
  return looped;
});

const upstreamEnded = new SyncTransportError({
  reason: "disconnected",
  message: "Upstream ended",
});

export interface HubOptions {
  readonly bus: TabBus;
  readonly upstream: TransportInterface;
  readonly hubId?: string;
  readonly bufferLimit?: number;
  readonly reconnectSchedule?: Schedule.Schedule<unknown, SyncTransportError>;
  readonly scopeReleaseGrace?: Duration.Input;
}

const isControl = (packet: SyncPacket) =>
  packet._tag === "Bootstrap" ||
  packet._tag === "Reset" ||
  packet._tag === "ScopeHydrate" ||
  packet._tag === "ScopeDeltas" ||
  packet._tag === "ScopeEvict";

export const filterCatchup = (
  packets: ReadonlyArray<SyncPacket>,
  sinceSeq: SyncSeq,
  options: { readonly replayReset: boolean },
): ReadonlyArray<SyncPacket> => {
  const out: Array<SyncPacket> = [];
  let afterSeq = sinceSeq;
  for (const packet of packets) {
    switch (packet._tag) {
      case "Reset":
        if (options.replayReset || packet.snapshot.syncSeq > afterSeq) {
          out.push(packet);
          afterSeq = packet.snapshot.syncSeq;
        }
        break;
      case "Bootstrap":
        if (afterSeq === syncSeqZero || packet.snapshot.syncSeq > afterSeq) {
          out.push(packet);
          afterSeq = packet.snapshot.syncSeq;
        }
        break;
      case "Delta":
        if (packet.delta.seq > afterSeq) out.push(packet);
        break;
      case "DeltaBatch":
        if (packet.syncSeq > afterSeq) out.push(packet);
        break;
      case "ScopeHydrate":
      case "ScopeDeltas":
      case "ScopeEvict":
        if (packet.syncSeq >= afterSeq) out.push(packet);
        break;
    }
  }
  return out;
};

const purgeScopeFromBuffer = (
  packets: ReadonlyArray<SyncPacket>,
  scope: ScopeId,
): Array<SyncPacket> => {
  const next: Array<SyncPacket> = [];
  for (const packet of packets) {
    switch (packet._tag) {
      case "Bootstrap":
      case "Reset":
        next.push({
          ...packet,
          snapshot: {
            ...packet.snapshot,
            records: packet.snapshot.records.filter((record) => record.scope !== scope),
          },
        });
        break;
      case "Delta":
        if (packet.delta.scope !== scope) next.push(packet);
        break;
      case "DeltaBatch": {
        const deltas = packet.deltas.filter((delta) => delta.scope !== scope);
        if (deltas.length > 0) next.push({ ...packet, deltas });
        break;
      }
      case "ScopeHydrate":
      case "ScopeDeltas":
      case "ScopeEvict":
        if (packet.scope !== scope) next.push(packet);
        break;
    }
  }
  return next;
};

export const runHub = Effect.fnUntraced(function* (options: HubOptions) {
  const { bus, upstream } = options;
  const recovery = makeScopeRecovery();
  const hubId = options.hubId ?? (yield* randomUuid);
  const bufferLimit = options.bufferLimit ?? 2_000;
  const reconnectSchedule =
    options.reconnectSchedule ?? cappedExponential("250 millis", "30 seconds");
  const scopeReleaseGrace = Duration.fromInputUnsafe(
    options.scopeReleaseGrace ?? Duration.seconds(10),
  );
  const hubScope = yield* Effect.scope;
  const ordered = yield* Semaphore.make(1);
  const prefetches =
    yield* Queue.unbounded<Extract<TabMessage, { readonly _tag: "PrefetchScope" }>>();
  let buffer: Array<SyncPacket> = [];
  let floorSeq: SyncSeq = syncSeqZero;
  let lostControlSeq: SyncSeq | null = null;
  let hubSeq: SyncSeq = syncSeqZero;
  let upstreamStreamId: SyncStreamId | null = null;
  let started = false;
  let upstreamLive = false;
  let upstreamScopes = new Set<ScopeId>();
  const lateAcquires = new Map<ScopeId, SyncSeq>();
  let waiting: Array<Extract<TabMessage, { readonly _tag: "Subscribe" }>> = [];

  const activeScopes = new Map<ScopeId, { readonly owners: Set<string>; sinceSeq: SyncSeq }>();
  const revokedScopes = new Map<ScopeId, SyncSeq>();
  const releaseTimers = yield* FiberMap.make<ScopeId>();

  const post = (message: TabMessage) => ordered.withPermits(1)(bus.post(message));

  const remember = (packet: SyncPacket): Effect.Effect<boolean> =>
    Effect.gen(function* () {
      if (packet._tag === "Reset" || packet._tag === "Bootstrap") {
        if (packet._tag === "Reset") {
          revokedScopes.clear();
        } else {
          for (const [scope, revokedSeq] of revokedScopes) {
            if (revokedSeq <= packet.snapshot.syncSeq) revokedScopes.delete(scope);
          }
        }
        buffer = [packet];
        floorSeq = syncSeqZero;
        lostControlSeq = null;
        hubSeq = packet.snapshot.syncSeq;
        return true;
      }
      if (packet._tag === "ScopeEvict") {
        const prev = revokedScopes.get(packet.scope);
        if (prev === undefined || packet.syncSeq > prev) {
          revokedScopes.set(packet.scope, packet.syncSeq);
        }
        activeScopes.delete(packet.scope);
        yield* FiberMap.remove(releaseTimers, packet.scope);
        buffer = purgeScopeFromBuffer(buffer, packet.scope);
      } else if (packet._tag === "ScopeHydrate" || packet._tag === "ScopeDeltas") {
        const revokedSeq = revokedScopes.get(packet.scope);
        if (revokedSeq !== undefined && packet.syncSeq <= revokedSeq) {
          return false;
        }
        if (revokedSeq !== undefined) revokedScopes.delete(packet.scope);
      } else if (packet._tag === "Delta" && packet.delta.scope !== null) {
        const revokedSeq = revokedScopes.get(packet.delta.scope);
        if (revokedSeq !== undefined && packet.delta.seq <= revokedSeq) {
          return false;
        }
      }
      buffer.push(packet);
      const seq = packetSeq(packet);
      if (seq > hubSeq && packet._tag !== "ScopeHydrate" && packet._tag !== "ScopeDeltas") {
        hubSeq = seq;
      }
      while (buffer.length > bufferLimit) {
        const dropped = buffer.shift();
        if (dropped === undefined) break;
        const droppedSeq = packetSeq(dropped);
        if (droppedSeq > floorSeq) floorSeq = droppedSeq;
        if (isControl(dropped) && (lostControlSeq === null || droppedSeq > lostControlSeq)) {
          lostControlSeq = droppedSeq;
        }
      }
      return true;
    });

  const needsBootstrap = (sinceSeq: SyncSeq) =>
    sinceSeq < floorSeq ||
    sinceSeq > hubSeq ||
    (lostControlSeq !== null && sinceSeq <= lostControlSeq);

  const freshBootstrap = Stream.suspend(() => upstream.stream(syncSeqZero)).pipe(
    Stream.take(1),
    Stream.runHead,
    Effect.map(Option.filter((packet) => packet._tag === "Bootstrap")),
    Effect.orElseSucceed(() => Option.none()),
  );

  const answer = Effect.fnUntraced(function* (
    request: Extract<TabMessage, { readonly _tag: "Subscribe" }>,
  ) {
    const prefix: Array<SyncPacket> = [];
    let baseSeq = request.sinceSeq;
    if (needsBootstrap(request.sinceSeq)) {
      const bootstrap = yield* freshBootstrap;
      if (Option.isNone(bootstrap)) {
        yield* post({
          _tag: "CatchupFailed",
          hubId,
          tabId: request.tabId,
          subscriptionId: request.subscriptionId,
          message: "Sync hub could not fetch a fresh snapshot",
        });
        return;
      }
      prefix.push(bootstrap.value);
      baseSeq = packetSeq(bootstrap.value);
    }
    yield* ordered.withPermits(1)(
      Effect.suspend(() => {
        const tail = filterCatchup(buffer, baseSeq, { replayReset: prefix.length === 0 });
        const packets =
          prefix.length === 0 && tail.length === 0
            ? [{ _tag: "DeltaBatch" as const, deltas: [], syncSeq: hubSeq }]
            : [...prefix, ...tail];
        return bus.post({
          _tag: "Catchup",
          hubId,
          tabId: request.tabId,
          subscriptionId: request.subscriptionId,
          packets,
        });
      }),
    );
  });

  const acquireScopeOwner = Effect.fnUntraced(function* (
    tabId: string,
    scope: ScopeId,
    sinceSeq: SyncSeq,
    sendUpstream: boolean,
  ) {
    yield* FiberMap.remove(releaseTimers, scope);
    const entry = activeScopes.get(scope);
    const wasEmpty = entry === undefined;
    if (entry === undefined) {
      activeScopes.set(scope, { owners: new Set([tabId]), sinceSeq });
    } else {
      entry.owners.add(tabId);
      if (sinceSeq < entry.sinceSeq) entry.sinceSeq = sinceSeq;
    }
    if (!sendUpstream) return;
    if (!upstreamLive) {
      const late = lateAcquires.get(scope);
      if (late === undefined || sinceSeq < late) lateAcquires.set(scope, sinceSeq);
      return;
    }
    if (wasEmpty || !upstreamScopes.has(scope)) yield* subscribeUpstream(scope, sinceSeq);
    else yield* refreshUpstream(scope, sinceSeq);
  });

  const subscribeUpstream = (scope: ScopeId, sinceSeq: SyncSeq) =>
    Effect.suspend(() => {
      const streamId = upstreamStreamId;
      if (streamId === null || upstream.subscribeScope === undefined) return Effect.void;
      upstreamScopes.add(scope);
      return Effect.forkIn(
        recovery.control(streamId, upstream.subscribeScope(streamId, scope, sinceSeq)),
        hubScope,
      ).pipe(Effect.asVoid);
    });

  const refreshUpstream = (scope: ScopeId, sinceSeq: SyncSeq) =>
    upstream.prefetchScope === undefined || upstreamStreamId === null
      ? Effect.void
      : Effect.forkIn(
          recovery.control(
            upstreamStreamId,
            upstream
              .prefetchScope(scope, sinceSeq)
              .pipe(
                Effect.flatMap((result) =>
                  result._tag === "ScopeDeltas" && result.deltas.length === 0
                    ? Effect.void
                    : ordered.withPermits(1)(
                        Effect.flatMap(remember(result), (accepted) =>
                          accepted
                            ? bus.post({ _tag: "Packet", hubId, packet: result })
                            : Effect.void,
                        ),
                      ),
                ),
              ),
          ),
          hubScope,
        ).pipe(Effect.asVoid);

  const reconcileUpstreamScopes = Effect.suspend(() => {
    const late = Array.from(lateAcquires);
    lateAcquires.clear();
    const missing = Array.from(activeScopes).filter(([scope]) => !upstreamScopes.has(scope));
    const refreshed = late.filter(
      ([scope]) => activeScopes.has(scope) && upstreamScopes.has(scope),
    );
    return Effect.all(
      [
        Effect.forEach(missing, ([scope, entry]) => subscribeUpstream(scope, entry.sinceSeq), {
          discard: true,
        }),
        Effect.forEach(refreshed, ([scope, sinceSeq]) => refreshUpstream(scope, sinceSeq), {
          discard: true,
        }),
      ],
      { discard: true },
    );
  });

  const executeUnsubscribe = (scope: ScopeId) =>
    Effect.suspend(() => {
      if (activeScopes.has(scope) || !upstreamLive || upstreamStreamId === null) return Effect.void;
      upstreamScopes.delete(scope);
      return upstream.unsubscribeScope === undefined
        ? Effect.void
        : recovery.control(upstreamStreamId, upstream.unsubscribeScope(upstreamStreamId, scope));
    });

  const releaseScopeOwner = Effect.fnUntraced(function* (tabId: string, scope: ScopeId) {
    const entry = activeScopes.get(scope);
    if (entry === undefined || !entry.owners.delete(tabId) || entry.owners.size > 0) return;
    activeScopes.delete(scope);
    if (Duration.isZero(scopeReleaseGrace)) {
      yield* executeUnsubscribe(scope);
      return;
    }
    yield* FiberMap.run(
      releaseTimers,
      scope,
      Effect.sleep(scopeReleaseGrace).pipe(Effect.andThen(executeUnsubscribe(scope))),
    );
  });

  const goLive = Effect.gen(function* () {
    upstreamLive = true;
    yield* reconcileUpstreamScopes;
    const queued = waiting;
    waiting = [];
    for (const request of queued) yield* answer(request);
  });

  const upstreamLoop = Stream.unwrap(
    Effect.gen(function* () {
      const streamId = SyncStreamId.make(yield* randomUuid);
      upstreamStreamId = streamId;
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          if (upstreamStreamId === streamId) upstreamStreamId = null;
        }),
      );
      const cursors: ReadonlyArray<ScopeCursor> = Array.from(
        activeScopes.entries(),
        ([scope, entry]) => ({ scope, sinceSeq: entry.sinceSeq }),
      );
      upstreamScopes = new Set(cursors.map((cursor) => cursor.scope));
      lateAcquires.clear();
      return recovery.watch(streamId, upstream.stream(hubSeq, { streamId, activeScopes: cursors }));
    }),
  ).pipe(
    Stream.concat(Stream.fail(upstreamEnded)),
    Stream.tap((packet) =>
      ordered.withPermits(1)(
        Effect.flatMap(remember(packet), (accepted) =>
          accepted ? bus.post({ _tag: "Packet", hubId, packet }) : Effect.void,
        ),
      ),
    ),
    Stream.onFirst(() => goLive),
    Stream.tapError(() =>
      Effect.suspend(() => {
        upstreamLive = false;
        return post({ _tag: "UpstreamDown", hubId });
      }),
    ),
    Stream.retry(reconnectSchedule),
    Stream.runDrain,
    Effect.ignore,
  );

  const prefetchLoop = Effect.forever(
    Effect.gen(function* () {
      const request = yield* Queue.take(prefetches);
      const reply =
        upstream.prefetchScope === undefined
          ? ({
              _tag: "Result" as const,
              result: {
                _tag: "ScopeDeltas" as const,
                scope: request.scope,
                deltas: [],
                syncSeq: hubSeq,
              },
            } satisfies typeof PrefetchReply.Type)
          : yield* upstream.prefetchScope(request.scope, request.sinceSeq).pipe(
              Effect.tap((result) =>
                result._tag === "ScopeDeltas" && result.deltas.length === 0
                  ? Effect.void
                  : ordered.withPermits(1)(remember(result)),
              ),
              Effect.match({
                onSuccess: (result) => ({ _tag: "Result" as const, result }),
                onFailure: (error) => ({
                  _tag: "Failed" as const,
                  reason: error.reason,
                  message: error.message,
                }),
              }),
            );
      yield* post({
        _tag: "PrefetchResult",
        hubId,
        tabId: request.tabId,
        requestId: request.requestId,
        result: reply,
      });
    }),
  );
  const handle = Effect.fnUntraced(function* (message: TabMessage) {
    switch (message._tag) {
      case "Subscribe": {
        for (const cursor of message.activeScopes ?? []) {
          yield* acquireScopeOwner(message.tabId, cursor.scope, cursor.sinceSeq, started);
        }
        if (!started) {
          started = true;
          hubSeq = message.sinceSeq;
          floorSeq = message.sinceSeq;
          yield* Effect.forkScoped(upstreamLoop);
        }
        if (upstreamLive) yield* answer(message);
        else waiting.push(message);
        return;
      }
      case "ScopeAcquire": {
        yield* acquireScopeOwner(message.tabId, message.scope, message.sinceSeq, true);
        return;
      }
      case "ScopeRelease": {
        yield* releaseScopeOwner(message.tabId, message.scope);
        return;
      }
      case "TabGone": {
        for (const [scope, entry] of Array.from(activeScopes.entries())) {
          if (entry.owners.has(message.tabId)) {
            yield* releaseScopeOwner(message.tabId, scope);
          }
        }
        return;
      }
      case "PrefetchScope": {
        yield* Queue.offer(prefetches, message);
        return;
      }
      default:
        return;
    }
  });

  const inbox = yield* bus.messages;
  yield* Effect.addFinalizer(() => post({ _tag: "UpstreamDown", hubId }));
  yield* Effect.forkScoped(prefetchLoop);
  yield* post({ _tag: "HubUp", hubId });
  return yield* Effect.forever(PubSub.take(inbox).pipe(Effect.flatMap(handle)));
});

interface HubWaiter<A> {
  readonly deferred: Deferred.Deferred<A, SyncTransportError>;
  readonly message: TabMessage;
}

export interface HubClient {
  readonly tabId: string;
  readonly stream: TransportInterface["stream"];
  readonly subscribeScope: NonNullable<TransportInterface["subscribeScope"]>;
  readonly unsubscribeScope: NonNullable<TransportInterface["unsubscribeScope"]>;
  readonly prefetchScope: NonNullable<TransportInterface["prefetchScope"]>;
  readonly peers: Pick<PeerChannelInterface, "broadcast" | "events">;
}

export const makeHubClient = Effect.fnUntraced(function* (options: {
  readonly bus: TabBus;
  readonly tabId?: string;
}) {
  const { bus } = options;
  const tabId = options.tabId ?? (yield* randomUuid);
  const incoming = yield* PubSub.unbounded<TabMessage>();
  const peerEvents = yield* PubSub.unbounded<PeerEvent>();
  const peerSubscription = yield* PubSub.subscribe(peerEvents);
  const prefetchWaiters = new Map<string, HubWaiter<ScopePrefetchResult>>();
  const localScopes = new Map<ScopeId, SyncSeq>();
  let currentHub: string | null = null;

  const settleWaiter = <A>(
    waiters: Map<string, HubWaiter<A>>,
    requestId: string,
    reply:
      | { readonly ok: true; readonly value: A }
      | {
          readonly ok: false;
          readonly reason: SyncTransportError["reason"];
          readonly message: string;
        },
  ) => {
    const waiter = waiters.get(requestId);
    waiters.delete(requestId);
    if (waiter === undefined) return Effect.void;
    return reply.ok
      ? Deferred.succeed(waiter.deferred, reply.value)
      : Deferred.fail(
          waiter.deferred,
          new SyncTransportError({ reason: reply.reason, message: reply.message }),
        );
  };

  const resendWaiting = Effect.gen(function* () {
    for (const [scope, sinceSeq] of localScopes.entries()) {
      yield* bus.post({ _tag: "ScopeAcquire", tabId, scope, sinceSeq });
    }
    for (const waiter of prefetchWaiters.values()) yield* bus.post(waiter.message);
  });

  const route = Effect.fnUntraced(function* (message: TabMessage) {
    switch (message._tag) {
      case "HubUp": {
        if (currentHub !== message.hubId) {
          currentHub = message.hubId;
          yield* resendWaiting;
        }
        break;
      }
      case "PrefetchResult": {
        if (message.tabId === tabId) {
          yield* settleWaiter(
            prefetchWaiters,
            message.requestId,
            message.result._tag === "Result"
              ? { ok: true, value: message.result.result }
              : { ok: false, reason: message.result.reason, message: message.result.message },
          );
        }
        break;
      }
      case "Outbox": {
        if (message.tabId !== tabId) {
          yield* PubSub.publish(peerEvents, message.event);
        }
        break;
      }
      case "SignOut": {
        if (message.tabId !== tabId) yield* PubSub.publish(peerEvents, { _tag: "SignedOut" });
        break;
      }
      default:
        break;
    }
    yield* PubSub.publish(incoming, message);
  });

  const inbox = yield* bus.messages;
  yield* Effect.forkScoped(Effect.forever(PubSub.take(inbox).pipe(Effect.flatMap(route))));
  yield* Effect.addFinalizer(() =>
    Effect.suspend(() => {
      localScopes.clear();
      return bus.post({ _tag: "TabGone", tabId });
    }),
  );

  if (typeof globalThis.addEventListener === "function") {
    const runNow = yield* FiberSet.makeRuntime();
    const onPageHide = () => {
      runNow(bus.post({ _tag: "TabGone", tabId }));
    };
    globalThis.addEventListener("pagehide", onPageHide);
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        globalThis.removeEventListener("pagehide", onPageHide);
      }),
    );
  }

  const awaitHubRequest = <A>(
    waiters: Map<string, HubWaiter<A>>,
    makeMessage: (requestId: string) => TabMessage,
  ) =>
    Effect.flatMap(randomUuid, (requestId) =>
      Effect.gen(function* () {
        const deferred = yield* Deferred.make<A, SyncTransportError>();
        const message = makeMessage(requestId);
        waiters.set(requestId, { deferred, message });
        yield* bus.post(message);
        return yield* Deferred.await(deferred);
      }).pipe(Effect.ensuring(Effect.sync(() => waiters.delete(requestId)))),
    );

  const subscribeScope = (_streamId: SyncStreamId, scope: ScopeId, sinceSeq: SyncSeq) =>
    Effect.suspend(() => {
      localScopes.set(scope, sinceSeq);
      return bus.post({ _tag: "ScopeAcquire", tabId, scope, sinceSeq });
    });

  const unsubscribeScope = (_streamId: SyncStreamId, scope: ScopeId) =>
    Effect.suspend(() => {
      localScopes.delete(scope);
      return bus.post({ _tag: "ScopeRelease", tabId, scope });
    });

  const prefetchScope = (scope: ScopeId, sinceSeq: SyncSeq) =>
    awaitHubRequest(prefetchWaiters, (requestId) => ({
      _tag: "PrefetchScope",
      tabId,
      requestId,
      scope,
      sinceSeq,
    }));
  const stream = (
    sinceSeq: SyncSeq,
    streamOptions?: StreamOptions,
  ): Stream.Stream<SyncPacket, SyncTransportError> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const subscription = yield* PubSub.subscribe(incoming);
        let subscriptionId = yield* randomUuid;
        let attachedHub: string | null = null;
        for (const cursor of streamOptions?.activeScopes ?? []) {
          localScopes.set(cursor.scope, cursor.sinceSeq);
        }
        const subscribe = Effect.flatMap(randomUuid, (nextSubscriptionId) => {
          subscriptionId = nextSubscriptionId;
          return bus.post({
            _tag: "Subscribe",
            tabId,
            subscriptionId,
            sinceSeq,
            ...(streamOptions?.activeScopes === undefined
              ? {}
              : { activeScopes: streamOptions.activeScopes }),
          });
        });
        yield* subscribe;
        const step = Effect.fnUntraced(function* (
          message: TabMessage,
        ): Effect.fn.Return<ReadonlyArray<SyncPacket>, SyncTransportError> {
          switch (message._tag) {
            case "Catchup": {
              if (message.subscriptionId !== subscriptionId) return [];
              attachedHub = message.hubId;
              return message.packets;
            }
            case "CatchupFailed": {
              if (message.subscriptionId !== subscriptionId) return [];
              return yield* new SyncTransportError({
                reason: "disconnected",
                message: message.message,
              });
            }
            case "Packet":
              return attachedHub === message.hubId ? [message.packet] : [];
            case "HubUp": {
              if (attachedHub === null) {
                yield* subscribe;
                return [];
              }
              if (attachedHub === message.hubId) return [];
              return yield* new SyncTransportError({
                reason: "hub-changed",
                message: "Sync hub changed",
              });
            }
            case "UpstreamDown": {
              if (attachedHub !== null && attachedHub !== message.hubId) return [];
              return yield* new SyncTransportError({
                reason: "disconnected",
                message: "Sync hub lost its upstream connection",
              });
            }
            default:
              return [];
          }
        });
        return Stream.fromSubscription(subscription).pipe(
          Stream.mapEffect(step),
          Stream.flattenIterable,
        );
      }),
    );

  const broadcast = (event: OutboxEvent) => bus.post({ _tag: "Outbox", tabId, event });

  const client: HubClient = {
    tabId,
    stream,
    subscribeScope,
    unsubscribeScope,
    prefetchScope,
    peers: { broadcast, events: Stream.fromSubscription(peerSubscription) },
  };
  return client;
});

interface Leadership {
  readonly leading: boolean;
  readonly working: number;
}

const runWhileLeading = <E, R>(
  election: LeaderElection,
  leadership: SubscriptionRef.SubscriptionRef<Leadership>,
  hub: Effect.Effect<never, E, R>,
) => {
  const workStopped = SubscriptionRef.changes(leadership).pipe(
    Stream.filter((state) => state.working === 0),
    Stream.take(1),
    Stream.runDrain,
  );
  return election.runAsLeader(
    Effect.scoped(
      Effect.acquireRelease(
        SubscriptionRef.update(leadership, (state) => ({ ...state, leading: true })),
        () =>
          SubscriptionRef.update(leadership, (state) => ({ ...state, leading: false })).pipe(
            Effect.andThen(workStopped),
          ),
      ).pipe(Effect.andThen(hub)),
    ),
  );
};

const leadWith =
  (leadership: SubscriptionRef.SubscriptionRef<Leadership>) =>
  (work: Effect.Effect<void>): Effect.Effect<never> => {
    const started = SubscriptionRef.modify(leadership, (state) =>
      state.leading
        ? ([true, { ...state, working: state.working + 1 }] as const)
        : ([false, state] as const),
    );
    const stopped = SubscriptionRef.update(leadership, (state) => ({
      ...state,
      working: state.working - 1,
    }));
    const guarded = Effect.uninterruptibleMask((restore) =>
      Effect.flatMap(started, (leading) =>
        leading ? restore(work).pipe(Effect.ensuring(stopped)) : Effect.void,
      ),
    );
    return SubscriptionRef.changes(leadership).pipe(
      Stream.map((state) => state.leading),
      Stream.changes,
      Stream.switchMap((leading) => (leading ? Stream.fromEffect(guarded) : Stream.empty)),
      Stream.runDrain,
      Effect.andThen(Effect.never),
    );
  };

const hubClientContext = (
  client: HubClient,
  upstream: TransportInterface,
  election: LeaderElection,
  leadership: SubscriptionRef.SubscriptionRef<Leadership>,
  shutdown: Effect.Effect<void>,
) =>
  Context.make(
    SyncTransport,
    SyncTransport.of({
      stream: client.stream,
      mutate: upstream.mutate,
      subscribeScope: client.subscribeScope,
      unsubscribeScope: client.unsubscribeScope,
      prefetchScope: client.prefetchScope,
    }),
  ).pipe(
    Context.add(
      PeerChannel,
      PeerChannel.of({
        ...client.peers,
        isLeader: Effect.map(SubscriptionRef.get(leadership), (state) => state.leading),
        lead: leadWith(leadership),
        siblings: true,
        attend: election.attend,
        isPresent: election.isPresent,
        shutdown,
      }),
    ),
  );

const signOutAndClose = Effect.fnUntraced(function* (
  bus: TabBus,
  tabId: string,
  coordinator: Scope.Closeable,
) {
  const closed = yield* Deferred.make<void>();
  let started = false;
  return Effect.suspend(() => {
    if (started) return Deferred.await(closed);
    started = true;
    return bus
      .post({ _tag: "SignOut", tabId })
      .pipe(
        Effect.andThen(Scope.close(coordinator, Exit.void)),
        Effect.ensuring(Deferred.done(closed, Exit.void)),
        Effect.uninterruptible,
        Effect.andThen(Deferred.await(closed)),
      );
  });
});

export interface CoordinatedOptions {
  readonly bus: Effect.Effect<TabBus, never, Scope.Scope>;
  readonly election: LeaderElection;
  readonly upstream: Layer.Layer<SyncTransport>;
  readonly tabId?: string;
  readonly bufferLimit?: number;
  readonly reconnectSchedule?: Schedule.Schedule<unknown, SyncTransportError>;
  readonly scopeReleaseGrace?: Duration.Input;
}

export const layerCoordinated = (
  options: CoordinatedOptions,
): Layer.Layer<SyncTransport | PeerChannel> =>
  Layer.effectContext(
    Effect.gen(function* () {
      const coordinator = yield* Scope.fork(yield* Effect.scope);
      const leadership = yield* SubscriptionRef.make<Leadership>({ leading: false, working: 0 });
      const bus = yield* Effect.flatMap(options.bus, withLoopback).pipe(Scope.provide(coordinator));
      const client = yield* makeHubClient({
        bus,
        ...(options.tabId === undefined ? {} : { tabId: options.tabId }),
      }).pipe(Scope.provide(coordinator));
      const upstream = Context.get(
        yield* Layer.buildWithScope(options.upstream, coordinator),
        SyncTransport,
      );
      const lead = runHub({
        bus,
        upstream,
        ...(options.bufferLimit === undefined ? {} : { bufferLimit: options.bufferLimit }),
        ...(options.reconnectSchedule === undefined
          ? {}
          : { reconnectSchedule: options.reconnectSchedule }),
        ...(options.scopeReleaseGrace === undefined
          ? {}
          : { scopeReleaseGrace: options.scopeReleaseGrace }),
      });
      yield* Effect.forkIn(
        runWhileLeading(options.election, leadership, Effect.scoped(lead)),
        coordinator,
      );
      return hubClientContext(
        client,
        upstream,
        options.election,
        leadership,
        yield* signOutAndClose(bus, client.tabId, coordinator),
      );
    }),
  );

export const broadcastChannelBus = (name: string): Effect.Effect<TabBus, never, Scope.Scope> =>
  Effect.gen(function* () {
    const broadcast = yield* Effect.acquireRelease(
      Effect.sync(() => new BroadcastChannel(name)),
      (opened) => Effect.sync(() => opened.close()),
    );
    const inbox = yield* PubSub.unbounded<TabMessage>();
    broadcast.addEventListener("message", (event) => publishDecoded(inbox, event));
    return busFromHub(inbox, broadcast.postMessage.bind(broadcast));
  });

export interface LockManagerLike {
  readonly request: (
    name: string,
    options: { readonly signal: AbortSignal },
    callback: () => Promise<void>,
  ) => Promise<unknown>;
  readonly query: () => Promise<{
    readonly held?: ReadonlyArray<{ readonly name?: string | undefined }> | undefined;
  }>;
}

const navigatorLocks = (): LockManagerLike => globalThis.navigator.locks;

const holdLock = (locks: LockManagerLike, name: string) =>
  Effect.gen(function* () {
    const controller = new AbortController();
    const released = yield* Deferred.make<void>();
    const holdWhile = yield* FiberSet.makeRuntimePromise<never, void>();
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => controller.abort()).pipe(
        Effect.andThen(Deferred.succeed(released, undefined)),
      ),
    );
    yield* Effect.callback<void>((resume, signal) => {
      signal.addEventListener("abort", () => controller.abort());
      locks
        .request(name, { signal: controller.signal }, () =>
          controller.signal.aborted
            ? Promise.resolve()
            : holdWhile(
                Effect.sync(() => resume(Effect.void)).pipe(
                  Effect.andThen(Deferred.await(released)),
                ),
              ),
        )
        .catch(() => undefined);
    });
  });

export interface ElectionLockNames {
  readonly leader: string;
  readonly presence: string;
}

export const navigatorLocksElection = (
  names: ElectionLockNames,
  locks: () => LockManagerLike = navigatorLocks,
): LeaderElection => {
  const presenceLock = (clientId: ClientId) => `${names.presence}${clientId}`;
  return {
    runAsLeader: (effect) => Effect.scoped(Effect.andThen(holdLock(locks(), names.leader), effect)),
    attend: (clientId) =>
      Effect.scoped(Effect.andThen(holdLock(locks(), presenceLock(clientId)), Effect.never)),
    isPresent: (clientId) =>
      Effect.tryPromise(() => locks().query()).pipe(
        Effect.map(({ held }) => (held ?? []).some(({ name }) => name === presenceLock(clientId))),
        Effect.orElseSucceed(() => false),
      ),
  };
};

export const coordinationNames = (name: string) => ({
  bus: `${name}:p${tabProtocol}:bus`,
  election: { leader: `${name}:p${tabProtocol}:leader`, presence: `${name}:tab:` },
});

export type TabCoordination = "broadcast-channel" | "single-tab";

const hasNavigatorLocks = () =>
  typeof globalThis.navigator === "object" &&
  "locks" in globalThis.navigator &&
  globalThis.navigator.locks !== undefined;

export const detectTabCoordination = (): TabCoordination =>
  typeof globalThis.BroadcastChannel === "function" && hasNavigatorLocks()
    ? "broadcast-channel"
    : "single-tab";

export const layerAuto = (options: {
  readonly name: string;
  readonly upstream: Layer.Layer<SyncTransport>;
}): Layer.Layer<SyncTransport | PeerChannel> => {
  if (detectTabCoordination() === "broadcast-channel") {
    const names = coordinationNames(options.name);
    return layerCoordinated({
      bus: broadcastChannelBus(names.bus),
      election: navigatorLocksElection(names.election),
      upstream: options.upstream,
    });
  }
  return Layer.merge(options.upstream, PeerChannel.none);
};
