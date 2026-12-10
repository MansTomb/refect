import {
  Clock,
  Context,
  Duration,
  Effect,
  FiberSet,
  Layer,
  Queue,
  Schedule,
  Semaphore,
  Stream,
} from "effect";
import type { ClientId, MutationId, MutationOutcome, SyncScope } from "../protocol";
import {
  makeMutationId,
  type DispatchPhase,
  type EntityRef,
  type MutationHandle,
  type MutationSettlement,
  type MutationRejection,
  type OptimisticPatch,
  type PendingMutation,
  type SyncStorageError,
  type SyncTransportError,
} from "./model";
import type { SettledRow } from "./outbox-plan";
import { SyncStore, type OutboxEntry } from "./store";
import {
  PeerChannel,
  SyncTransport,
  answerWithin,
  defaultAnswerDeadline,
  outboxChanged,
  type PeerEvent,
} from "./transport";

export interface MutationInput {
  readonly kind: string;
  readonly payload: unknown;
  readonly patches: ReadonlyArray<OptimisticPatch>;
  readonly mutationId?: MutationId;
  readonly coalesceKey?: string;
  readonly scope?: SyncScope;
  readonly creates?: ReadonlyArray<EntityRef>;
  readonly dependsOn?: ReadonlyArray<EntityRef>;
  readonly after?: "scope";
}

export interface Interface {
  readonly mutate: (input: MutationInput) => Effect.Effect<MutationHandle, SyncStorageError>;
  readonly rejections: Stream.Stream<MutationRejection>;
  readonly pending: Effect.Effect<ReadonlyArray<PendingMutation>>;
  readonly handlePeer: (event: PeerEvent) => Effect.Effect<void>;
  readonly wake: Effect.Effect<void>;
  readonly run: Effect.Effect<never>;
}

export interface MutationOutboxOptions {
  readonly clientId: ClientId;
  readonly retrySchedule?: Schedule.Schedule<unknown, SyncTransportError>;
  readonly answerDeadline?: Duration.Input;
  readonly laneBound?: number;
}

export const defaultLaneBound = 4;

export const cappedExponential = (
  base: Duration.Input,
  cap: Duration.Input,
): Schedule.Schedule<Duration.Duration> =>
  Schedule.min([Schedule.exponential(base), Schedule.spaced(cap)]);

export const defaultRetrySchedule = cappedExponential("250 millis", "30 seconds").pipe(
  Schedule.jittered,
);

type Dispatch =
  | { readonly _tag: "Outcome"; readonly outcome: MutationOutcome }
  | { readonly _tag: "Settled" }
  | { readonly _tag: "Protocol"; readonly message: string }
  | { readonly _tag: "Exhausted" }
  | { readonly _tag: "Unstored"; readonly error: SyncStorageError };

const settledElsewhere: Dispatch = { _tag: "Settled" };

const outcomeSettlement = (outcome: MutationOutcome): MutationSettlement =>
  outcome._tag === "Applied"
    ? { _tag: "Applied", syncSeq: outcome.syncSeq }
    : { _tag: "Rejected", code: outcome.code, message: outcome.message };

export const makeMutationOutbox = Effect.fnUntraced(function* (options: MutationOutboxOptions) {
  const store = yield* SyncStore;
  const transport = yield* SyncTransport;
  const peers = yield* PeerChannel;
  const retrySchedule = options.retrySchedule ?? defaultRetrySchedule;
  const answered = answerWithin(options.answerDeadline ?? defaultAnswerDeadline);
  const laneBound = options.laneBound ?? defaultLaneBound;
  yield* store.setSiblings(peers.siblings);
  const wake = yield* Queue.sliding<void>(1);
  const changedElsewhere = yield* Queue.sliding<void>(1);

  const announce = (settled: ReadonlyArray<SettledRow>) =>
    settled.length === 0 ? Effect.void : peers.broadcast(outboxChanged);

  const settle = (mutationId: MutationId, settlement: MutationSettlement) =>
    store.settle(mutationId, settlement).pipe(
      Effect.flatMap(announce),
      Effect.catch((error) =>
        Effect.logWarning("A settled write could not be stored; it will be resent", error).pipe(
          Effect.andThen(store.park(mutationId)),
        ),
      ),
    );

  const setPhase = (mutationId: MutationId, phase: DispatchPhase) =>
    store
      .setPhase(mutationId, phase)
      .pipe(Effect.andThen(peers.broadcast({ _tag: "Phase", mutationId, phase })));

  const send = (entry: OutboxEntry, slots: Semaphore.Semaphore): Effect.Effect<Dispatch> => {
    const mutationId = entry.mutation.envelope.mutationId;
    let marked = false;
    const markedSent = Effect.suspend(() =>
      marked
        ? Effect.succeed(true)
        : Effect.map(store.markSent([mutationId]), (open) => {
            marked = true;
            return open.length > 0;
          }),
    );
    const attempt = slots.withPermits(1)(
      Effect.flatMap(store.unsettled(mutationId), (unsettled) =>
        unsettled
          ? Effect.matchEffect(markedSent, {
              onFailure: (error) => Effect.succeed<Dispatch>({ _tag: "Unstored", error }),
              onSuccess: (sendable) =>
                sendable
                  ? setPhase(mutationId, "sending").pipe(
                      Effect.andThen(answered(transport.mutate(entry.mutation.envelope))),
                      Effect.map((outcome): Dispatch => ({ _tag: "Outcome", outcome })),
                    )
                  : Effect.never,
            })
          : Effect.never,
      ),
    );
    return attempt.pipe(
      Effect.tapError((error) =>
        error.reason === "protocol" ? Effect.void : setPhase(mutationId, "retrying"),
      ),
      Effect.retry({ schedule: retrySchedule, while: (error) => error.reason !== "protocol" }),
      Effect.catch((error) =>
        Effect.succeed<Dispatch>(
          error.reason === "protocol"
            ? { _tag: "Protocol", message: error.message }
            : { _tag: "Exhausted" },
        ),
      ),
    );
  };

  const dispatch = Effect.fnUntraced(function* (entry: OutboxEntry, slots: Semaphore.Semaphore) {
    const mutationId = entry.mutation.envelope.mutationId;
    const result = yield* Effect.race(
      send(entry, slots),
      Effect.as(store.awaitSettled(mutationId), settledElsewhere),
    );
    switch (result._tag) {
      case "Outcome":
        return yield* settle(mutationId, outcomeSettlement(result.outcome));
      case "Protocol":
        return yield* settle(mutationId, {
          _tag: "Rejected",
          code: "protocol",
          message: result.message,
        });
      case "Exhausted":
        yield* Queue.clear(wake);
        return yield* store.park(mutationId);
      case "Unstored":
        yield* Effect.logWarning("A write could not be marked as sent; it waits", result.error);
        return yield* store.park(mutationId);
      case "Settled":
        return;
    }
  });

  const lane = (entry: OutboxEntry, slots: Semaphore.Semaphore) =>
    dispatch(entry, slots).pipe(Effect.ensuring(store.release(entry.mutation.envelope.mutationId)));

  const dispatchLanes = Effect.scoped(
    Effect.gen(function* () {
      const lanes = yield* FiberSet.make();
      const slots = yield* Semaphore.make(laneBound);
      return yield* Effect.forever(
        Effect.gen(function* () {
          for (const entry of yield* store.claimReady) {
            yield* FiberSet.run(lanes, lane(entry, slots));
          }
          const woken = yield* Effect.raceFirst(
            Effect.as(Queue.take(wake), true),
            Effect.as(store.outboxChanged, false),
          );
          if (woken) yield* store.unpark;
        }),
      );
    }),
  );

  const reconcile = store.reconcile.pipe(
    Effect.flatMap(announce),
    Effect.catch((error) => Effect.logWarning("The shared outbox could not be reloaded", error)),
  );

  const follow = Effect.forever(
    Effect.raceFirst(
      Queue.take(changedElsewhere),
      Effect.raceFirst(store.reconcileDue, Effect.sleep(store.reconcileInterval)),
    ).pipe(Effect.andThen(reconcile)),
  );

  const lead = Effect.scoped(
    Effect.acquireRelease(store.setCanonicalWriter(true), () =>
      store.flush.pipe(Effect.andThen(store.setCanonicalWriter(false))),
    ).pipe(Effect.andThen(reconcile), Effect.andThen(dispatchLanes)),
  );

  const notify = Effect.forever(
    Effect.flatMap(store.notices, ({ rejection, origin }) =>
      Effect.flatMap(peers.isPresent(origin), (present) =>
        present ? Effect.void : store.publishRejection(rejection),
      ),
    ),
  );

  const run = Effect.all([follow, peers.lead(lead), peers.attend(options.clientId), notify], {
    concurrency: "unbounded",
    discard: true,
  }).pipe(Effect.andThen(Effect.never));

  const mutate = Effect.fn("MutationOutbox.mutate")(function* (input: MutationInput) {
    const mutation: PendingMutation = {
      envelope: {
        mutationId: input.mutationId ?? (yield* makeMutationId),
        clientId: options.clientId,
        kind: input.kind,
        payload: input.payload,
        createdAt: yield* Clock.currentTimeMillis,
      },
      patches: input.patches,
      ...(input.scope === undefined ? {} : { scope: input.scope }),
      ...(input.coalesceKey === undefined ? {} : { coalesceKey: input.coalesceKey }),
      ...(input.scope === undefined ? {} : { scope: input.scope }),
      ...(input.creates === undefined || input.creates.length === 0
        ? {}
        : { creates: input.creates }),
      ...(input.dependsOn === undefined || input.dependsOn.length === 0
        ? {}
        : { dependsOn: input.dependsOn }),
      ...(input.after === undefined ? {} : { after: input.after }),
    };
    const mutationId = mutation.envelope.mutationId;
    const { settled } = yield* store.enqueue(mutation);
    yield* peers.broadcast(outboxChanged);
    yield* Queue.offer(wake, undefined);
    const handle: MutationHandle = {
      mutationId,
      settled,
      awaitObserved: Effect.andThen(store.claim(mutationId), settled),
    };
    return handle;
  });

  const handlePeer = Effect.fn("MutationOutbox.handlePeer")(function* (event: PeerEvent) {
    switch (event._tag) {
      case "SignedOut":
        return;
      case "Changed":
        yield* Queue.offer(changedElsewhere, undefined);
        return;
      case "Phase":
        return yield* store.setPhase(event.mutationId, event.phase);
    }
  });

  return MutationOutbox.of({
    mutate,
    rejections: store.rejections,
    pending: Effect.map(store.entries, (entries) => entries.map((entry) => entry.mutation)),
    handlePeer,
    wake: Queue.offer(wake, undefined).pipe(Effect.asVoid),
    run,
  });
});

export const layer = (
  options: MutationOutboxOptions,
): Layer.Layer<MutationOutbox, never, SyncStore | SyncTransport | PeerChannel> =>
  Layer.effect(MutationOutbox, makeMutationOutbox(options));

export class MutationOutbox extends Context.Service<MutationOutbox, Interface>()(
  "refect/client/MutationOutbox",
) {
  static readonly layer = layer;
  static readonly make = makeMutationOutbox;
}
