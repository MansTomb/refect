import { Effect, Layer, type Scope } from "effect";
import { Atom, AtomRegistry } from "effect/reactivity";
import { TestClock } from "effect/testing";
import type { SyncRecord, SyncScope } from "../src/protocol";

export const runTest = <A, E>(effect: Effect.Effect<A, E, Scope.Scope>) =>
  Effect.runPromise(effect.pipe(Effect.scoped, Effect.provide(TestClock.layer())));

export const eventually = Effect.fnUntraced(function* (
  check: Effect.Effect<boolean>,
  options: { readonly advance?: boolean; readonly attempts?: number } = {},
) {
  const attempts = options.attempts ?? 400;
  for (let attempt = 0; attempt < attempts; attempt += 1) {
    if (yield* check) return;
    if (options.advance === true) yield* TestClock.adjust("10 millis");
    else yield* Effect.yieldNow;
  }
  return yield* Effect.die(new Error("Condition was not reached"));
});

export const buildIn = <ROut, E>(scope: Scope.Scope, layer: Layer.Layer<ROut, E>) =>
  Layer.buildWithScope(layer, scope);

export const registryLayer = (registry: AtomRegistry.AtomRegistry) =>
  Layer.succeed(AtomRegistry.AtomRegistry, registry);

export const read = <A>(registry: AtomRegistry.AtomRegistry, atom: Atom.Atom<A>): A =>
  registry.get(atom);

export const observe = <A>(registry: AtomRegistry.AtomRegistry, atom: Atom.Atom<A>) => {
  const values: Array<A> = [];
  const cancel = registry.subscribe(atom, (value) => values.push(value), { immediate: true });
  return { values, cancel };
};

export const record = (
  entity: string,
  id: string,
  scope: SyncScope,
  value: unknown,
  updatedAt = 0,
): SyncRecord => ({ entity, id, scope, value, updatedAt });
