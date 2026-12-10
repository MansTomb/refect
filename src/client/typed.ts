import { Effect, Option, Schema, type SchemaAST } from "effect";
import { Atom } from "effect/reactivity";
import type { MutationId, SyncScope } from "../protocol";
import type { EntityRef, OptimisticPatch } from "./model";
import type { MutationInput } from "./outbox";

export interface SyncPatch {
  readonly toPatch: Effect.Effect<OptimisticPatch, Schema.SchemaError>;
}

export interface SyncEntity<A, I = A> {
  readonly kind: string;
  readonly schema: Schema.Codec<A, I>;
  readonly upsert: (id: string, scope: SyncScope, value: A) => SyncPatch;
  readonly merge: (id: string, fields: Partial<A>, scope?: SyncScope) => SyncPatch;
  readonly delete: (id: string) => SyncPatch;
  readonly entityView: (source: Atom.Atom<unknown>) => Atom.Atom<A | undefined>;
  readonly collectionView: (
    source: Atom.Atom<ReadonlyArray<unknown>>,
  ) => Atom.Atom<ReadonlyArray<A>>;
}

export interface CausalMetadata<P> {
  readonly scope?: (payload: P) => SyncScope;
  readonly creates?: (payload: P) => ReadonlyArray<EntityRef>;
  readonly dependsOn?: (payload: P) => ReadonlyArray<EntityRef>;
  readonly after?: "scope";
}

export interface SyncMutation<P, I = P> extends CausalMetadata<P> {
  readonly kind: string;
  readonly payload: Schema.Codec<P, I>;
  readonly optimistic: (payload: P) => ReadonlyArray<SyncPatch>;
  readonly coalesceKey?: (payload: P) => string;
}

const memoized = <K extends object, V>(cache: WeakMap<K, V>, key: K, make: () => V): V => {
  const known = cache.get(key);
  if (known !== undefined) return known;
  const created = make();
  cache.set(key, created);
  return created;
};

type FieldEncoder = (value: unknown) => Effect.Effect<unknown, Schema.SchemaError>;

const buildFieldEncoders = (ast: SchemaAST.AST): ReadonlyMap<string, FieldEncoder> => {
  const visited = new Set<SchemaAST.AST>();
  let current: SchemaAST.AST = ast;
  while (current._tag === "Suspend" && !visited.has(current)) {
    visited.add(current);
    current = current.thunk();
  }
  if (current._tag !== "Objects") return new Map();
  const encoders = new Map<string, FieldEncoder>();
  for (const prop of current.propertySignatures) {
    if (typeof prop.name !== "string") continue;
    encoders.set(
      prop.name,
      Schema.encodeUnknownEffect(Schema.make<Schema.Codec<unknown, unknown>>(prop.type)),
    );
  }
  return encoders;
};

export const defineSyncEntity = <A, I>(options: {
  readonly kind: string;
  readonly schema: Schema.Codec<A, I>;
}): SyncEntity<A, I> => {
  const { kind, schema } = options;
  const decodeOption = Schema.decodeUnknownOption(schema);
  const encode = Schema.encodeUnknownEffect(schema);
  const fieldEncoders = buildFieldEncoders(schema.ast);
  const decodedValues = new WeakMap<object, Option.Option<A>>();
  const entityViews = new WeakMap<Atom.Atom<unknown>, Atom.Atom<A | undefined>>();
  const collectionViews = new WeakMap<
    Atom.Atom<ReadonlyArray<unknown>>,
    Atom.Atom<ReadonlyArray<A>>
  >();
  const decode = (value: unknown): Option.Option<A> =>
    typeof value === "object" && value !== null
      ? memoized(decodedValues, value, () => decodeOption(value))
      : decodeOption(value);
  const encodeFields = (
    fields: Partial<A>,
  ): Effect.Effect<Record<string, unknown>, Schema.SchemaError> =>
    Effect.gen(function* () {
      const encoded: Record<string, unknown> = {};
      for (const [key, value] of Object.entries(fields)) {
        if (value === undefined) continue;
        const encodeField = fieldEncoders.get(key);
        encoded[key] = encodeField === undefined ? value : yield* encodeField(value);
      }
      return encoded;
    });
  return {
    kind,
    schema,
    upsert: (id, scope, value) => ({
      toPatch: Effect.map(encode(value), (encoded): OptimisticPatch => ({
        _tag: "Upsert",
        entity: kind,
        id,
        scope,
        value: encoded,
      })),
    }),
    merge: (id, fields, scope) => ({
      toPatch: Effect.map(encodeFields(fields), (encoded): OptimisticPatch => ({
        _tag: "Merge",
        entity: kind,
        id,
        ...(scope === undefined ? {} : { scope }),
        fields: encoded,
      })),
    }),
    delete: (id) => ({ toPatch: Effect.succeed({ _tag: "Delete", entity: kind, id }) }),
    entityView: (source) =>
      memoized(entityViews, source, () =>
        Atom.map(source, (value) =>
          value === undefined ? undefined : Option.getOrUndefined(decode(value)),
        ),
      ),
    collectionView: (source) =>
      memoized(collectionViews, source, () =>
        Atom.map(source, (values) => values.flatMap((value) => Option.toArray(decode(value)))),
      ),
  };
};

export const defineSyncMutation = <P, I>(
  options: CausalMetadata<P> & {
    readonly kind: string;
    readonly payload: Schema.Codec<P, I>;
    readonly optimistic?: (payload: P) => ReadonlyArray<SyncPatch>;
    readonly coalesceKey?: (payload: P) => string;
  },
): SyncMutation<P, I> => ({
  ...options,
  optimistic: options.optimistic ?? (() => []),
});

export const toMutationInput = Effect.fnUntraced(function* <P, I>(
  definition: SyncMutation<P, I>,
  payload: P,
  mutationId?: MutationId,
) {
  const encoded = yield* Schema.encodeUnknownEffect(definition.payload)(payload);
  const patches = yield* Effect.forEach(definition.optimistic(payload), (patch) => patch.toPatch);
  const coalesceKey = definition.coalesceKey?.(payload);
  const scope = definition.scope?.(payload);
  const creates = definition.creates?.(payload) ?? [];
  const dependsOn = definition.dependsOn?.(payload) ?? [];
  const input: MutationInput = {
    kind: definition.kind,
    payload: encoded,
    patches,
    ...(mutationId === undefined ? {} : { mutationId }),
    ...(coalesceKey === undefined ? {} : { coalesceKey }),
    ...(scope === undefined ? {} : { scope }),
    ...(creates.length === 0 ? {} : { creates }),
    ...(dependsOn.length === 0 ? {} : { dependsOn }),
    ...(definition.after === undefined ? {} : { after: definition.after }),
  };
  return input;
});
