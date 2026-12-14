import { Context, Deferred, Duration, Effect, Layer, Stream } from "effect";
import type {
  ClientId,
  MutationEnvelope,
  MutationId,
  MutationOutcome,
  ScopeCursor,
  ScopeId,
  ScopePrefetchResult,
  SyncPacket,
  SyncSeq,
  SyncStreamId,
} from "../protocol";
import { SyncTransportError, type DispatchPhase } from "./model";

export interface StreamOptions {
  readonly streamId?: SyncStreamId | undefined;
  readonly activeScopes?: ReadonlyArray<ScopeCursor> | undefined;
}

export interface Interface {
  readonly stream: (
    sinceSeq: SyncSeq,
    options?: StreamOptions,
  ) => Stream.Stream<SyncPacket, SyncTransportError>;
  readonly mutate: (
    envelope: MutationEnvelope,
  ) => Effect.Effect<MutationOutcome, SyncTransportError>;
  readonly subscribeScope?: (
    streamId: SyncStreamId,
    scope: ScopeId,
    sinceSeq: SyncSeq,
  ) => Effect.Effect<void, SyncTransportError>;
  readonly unsubscribeScope?: (
    streamId: SyncStreamId,
    scope: ScopeId,
  ) => Effect.Effect<void, SyncTransportError>;
  readonly prefetchScope?: (
    scope: ScopeId,
    sinceSeq: SyncSeq,
  ) => Effect.Effect<ScopePrefetchResult, SyncTransportError>;
}

export const defaultAnswerDeadline = Duration.seconds(90);

export const answerWithin =
  (deadline: Duration.Input) =>
  <A>(self: Effect.Effect<A, SyncTransportError>): Effect.Effect<A, SyncTransportError> =>
    Effect.timeoutOrElse(self, {
      duration: deadline,
      orElse: () =>
        Effect.fail(
          new SyncTransportError({
            reason: "timeout",
            message: "The server did not answer within the answer deadline",
          }),
        ),
    });

export const makeScopeRecovery = () => {
  let active:
    | { readonly id: SyncStreamId; readonly failed: Deferred.Deferred<never, SyncTransportError> }
    | undefined;
  const watch = (id: SyncStreamId, stream: Stream.Stream<SyncPacket, SyncTransportError>) =>
    Stream.unwrap(
      Effect.gen(function* () {
        const failed = yield* Deferred.make<never, SyncTransportError>();
        active = { id, failed };
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            if (active?.failed === failed) active = undefined;
          }),
        );
        return stream.pipe(Stream.interruptWhen(Deferred.await(failed)));
      }),
    );
  const control = (id: SyncStreamId, request: Effect.Effect<void, SyncTransportError>) =>
    request.pipe(
      answerWithin(defaultAnswerDeadline),
      Effect.catch((error) =>
        active?.id === id ? Deferred.fail(active.failed, error).pipe(Effect.asVoid) : Effect.void,
      ),
    );
  return { watch, control };
};

export class SyncTransport extends Context.Service<SyncTransport, Interface>()(
  "refect/client/SyncTransport",
) {}

export type OutboxEvent =
  | { readonly _tag: "Changed" }
  | { readonly _tag: "Phase"; readonly mutationId: MutationId; readonly phase: DispatchPhase };

export const outboxChanged: OutboxEvent = { _tag: "Changed" };

export type PeerEvent = OutboxEvent | { readonly _tag: "SignedOut" };

export interface PeerChannelInterface {
  readonly broadcast: (event: OutboxEvent) => Effect.Effect<void>;
  readonly events: Stream.Stream<PeerEvent>;
  readonly isLeader: Effect.Effect<boolean>;
  readonly lead: (work: Effect.Effect<void>) => Effect.Effect<never>;
  readonly siblings: boolean;
  readonly attend: (clientId: ClientId) => Effect.Effect<never>;
  readonly isPresent: (clientId: ClientId) => Effect.Effect<boolean>;
  readonly shutdown: Effect.Effect<void>;
}

export class PeerChannel extends Context.Service<PeerChannel, PeerChannelInterface>()(
  "refect/client/PeerChannel",
) {
  static readonly none: Layer.Layer<PeerChannel> = Layer.succeed(
    PeerChannel,
    PeerChannel.of({
      broadcast: () => Effect.void,
      events: Stream.never,
      isLeader: Effect.succeed(true),
      lead: (work) => Effect.andThen(work, Effect.never),
      siblings: false,
      attend: () => Effect.never,
      isPresent: () => Effect.succeed(false),
      shutdown: Effect.void,
    }),
  );
}
