import { Option, Schema } from "effect";
import { Atom } from "effect/reactivity";
import type { MutationId, SyncSeq } from "../protocol";
import type { DispatchPhase, EntityRef, OptimisticPatch } from "./model";
import type { OutboxEntry, OutboxView } from "./store";
import type { SyncEntity } from "./typed";

export type SyncPhase = DispatchPhase | "applied";

export type PendingEntityState =
  | { readonly _tag: "PendingCreate"; readonly phase: SyncPhase }
  | { readonly _tag: "PendingUpdate"; readonly phase: SyncPhase }
  | { readonly _tag: "PendingDelete"; readonly phase: SyncPhase };

export type EntitySyncState = { readonly _tag: "Synced" } | PendingEntityState;

export const synced: EntitySyncState = { _tag: "Synced" };

export type OverlayPatch<A> =
  | { readonly _tag: "Upsert"; readonly id: string; readonly value: A }
  | {
      readonly _tag: "Merge";
      readonly id: string;
      readonly fields: Readonly<Record<string, unknown>>;
    }
  | { readonly _tag: "Delete"; readonly id: string };

export interface OverlayOptions<A> {
  readonly isObserved?: (records: ReadonlyArray<A>, patch: OverlayPatch<A>) => boolean;
  readonly sourceSeq?: Atom.Atom<number>;
}

type ScopeLookup = (entity: string, id: string) => string | null | undefined;

const phaseOf = (view: OutboxView, entry: OutboxEntry): SyncPhase =>
  entry.appliedAtSeq !== null
    ? "applied"
    : (view.phases.get(entry.mutation.envelope.mutationId) ?? "queued");

const patchScope = (patch: OptimisticPatch): string | null | undefined =>
  patch._tag === "Delete" ? undefined : patch.scope;

interface Touch {
  readonly first: OutboxEntry;
  creator: OutboxEntry | undefined;
  deleted: boolean;
  scope: string | null | undefined;
}

const isRecord = (value: unknown): value is Readonly<Record<string, unknown>> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

export const pendingStatesOf = (
  view: OutboxView,
  entity: string,
  scopeOf: ScopeLookup,
): ReadonlyMap<
  string,
  { readonly state: PendingEntityState; readonly scope: string | null | undefined }
> => {
  const touched = new Map<string, Touch>();
  const touch = (id: string, entry: OutboxEntry): Touch => {
    const known = touched.get(id);
    if (known !== undefined) return known;
    const created: Touch = { first: entry, creator: undefined, deleted: false, scope: undefined };
    touched.set(id, created);
    return created;
  };
  for (const entry of view.entries) {
    for (const ref of entry.mutation.creates ?? []) {
      if (ref.entity !== entity) continue;
      const known = touch(ref.id, entry);
      known.creator ??= entry;
    }
    for (const patch of entry.mutation.patches) {
      if (patch.entity !== entity) continue;
      const known = touch(patch.id, entry);
      known.deleted = patch._tag === "Delete";
      known.scope = patchScope(patch) ?? known.scope;
    }
  }
  const states = new Map<
    string,
    { readonly state: PendingEntityState; readonly scope: string | null | undefined }
  >();
  for (const [id, { creator, first, deleted, scope }] of touched) {
    const state: PendingEntityState =
      creator !== undefined
        ? { _tag: "PendingCreate", phase: phaseOf(view, creator) }
        : deleted
          ? { _tag: "PendingDelete", phase: phaseOf(view, first) }
          : { _tag: "PendingUpdate", phase: phaseOf(view, first) };
    states.set(id, { state, scope: scope ?? scopeOf(entity, id) });
  }
  return states;
};

const sameStates = (
  left: ReadonlyMap<string, PendingEntityState>,
  right: ReadonlyMap<string, PendingEntityState>,
) =>
  left.size === right.size &&
  [...left].every(([id, state]) => {
    const other = right.get(id);
    return other !== undefined && other._tag === state._tag && other.phase === state.phase;
  });

export const pendingIdsAtom = (
  view: Atom.Atom<OutboxView>,
  entity: string,
  scope: string | null | undefined,
  scopeOf: ScopeLookup,
): Atom.Atom<ReadonlyMap<string, PendingEntityState>> => {
  let previous: ReadonlyMap<string, PendingEntityState> = new Map();
  return Atom.readable((get) => {
    const next = new Map<string, PendingEntityState>();
    for (const [id, pending] of pendingStatesOf(get(view), entity, scopeOf)) {
      if (scope === undefined || pending.scope === undefined || pending.scope === scope) {
        next.set(id, pending.state);
      }
    }
    if (sameStates(previous, next)) return previous;
    previous = next;
    return next;
  });
};

export const entitySyncStateAtom = (
  view: Atom.Atom<OutboxView>,
  entity: string,
  id: string,
  scopeOf: ScopeLookup,
): Atom.Atom<EntitySyncState> => {
  let previous: EntitySyncState = synced;
  return Atom.readable((get) => {
    const next = pendingStatesOf(get(view), entity, scopeOf).get(id)?.state ?? synced;
    if (
      next._tag === previous._tag &&
      (next._tag === "Synced" || (previous._tag !== "Synced" && next.phase === previous.phase))
    ) {
      return previous;
    }
    previous = next;
    return next;
  });
};

interface Overlaid {
  readonly key: string;
  readonly patch: OptimisticPatch;
  readonly appliedAtSeq: SyncSeq | null;
  readonly creates: boolean;
}

const patchesFor = (view: OutboxView, entity: string): ReadonlyArray<Overlaid> => {
  const out: Array<Overlaid> = [];
  const collect = (
    mutationId: MutationId,
    patches: ReadonlyArray<OptimisticPatch>,
    creates: ReadonlyArray<EntityRef>,
    appliedAtSeq: SyncSeq | null,
  ) => {
    const created = new Set(creates.filter((ref) => ref.entity === entity).map(({ id }) => id));
    patches.forEach((patch, index) => {
      if (patch.entity !== entity) return;
      out.push({
        key: `${mutationId}:${index}`,
        patch,
        appliedAtSeq,
        creates: created.has(patch.id),
      });
    });
  };
  const applied = [
    ...view.landing,
    ...view.entries.flatMap((entry) =>
      entry.appliedAtSeq === null
        ? []
        : [
            {
              mutationId: entry.mutation.envelope.mutationId,
              patches: entry.mutation.patches,
              creates: entry.mutation.creates ?? [],
              appliedAtSeq: entry.appliedAtSeq,
            },
          ],
    ),
  ].toSorted((a, b) => a.appliedAtSeq - b.appliedAtSeq);
  for (const landed of applied) {
    collect(landed.mutationId, landed.patches, landed.creates, landed.appliedAtSeq);
  }
  for (const entry of view.entries) {
    if (entry.appliedAtSeq !== null) continue;
    collect(
      entry.mutation.envelope.mutationId,
      entry.mutation.patches,
      entry.mutation.creates ?? [],
      null,
    );
  }
  return out;
};

const encodeJson = Schema.encodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

const sameJson = (left: unknown, right: unknown) =>
  Option.getOrUndefined(encodeJson(left)) === Option.getOrUndefined(encodeJson(right));

export const makeOverlay = <A extends { readonly id: string }, I>(
  definition: SyncEntity<A, I>,
  scope: string | null | undefined,
  source: Atom.Atom<ReadonlyArray<A>>,
  view: Atom.Atom<OutboxView>,
  options: OverlayOptions<A> = {},
): Atom.Atom<ReadonlyArray<A>> => {
  const decode = Schema.decodeUnknownOption(definition.schema);
  const encode = Schema.encodeUnknownOption(definition.schema);
  const shownByDefault = (creates: boolean, records: ReadonlyArray<A>, patch: OverlayPatch<A>) => {
    const record = records.find((candidate) => candidate.id === patch.id);
    const encoded = record === undefined ? undefined : Option.getOrUndefined(encode(record));
    const shows = (fields: unknown) =>
      isRecord(encoded) &&
      isRecord(fields) &&
      Object.entries(fields).every(([field, value]) => sameJson(encoded[field], value));
    switch (patch._tag) {
      case "Upsert":
        return creates ? record !== undefined : shows(Option.getOrUndefined(encode(patch.value)));
      case "Delete":
        return record === undefined;
      case "Merge":
        return shows(patch.fields);
    }
  };
  const observed = (creates: boolean, records: ReadonlyArray<A>, patch: OverlayPatch<A>) =>
    options.isObserved === undefined
      ? shownByDefault(creates, records, patch)
      : options.isObserved(records, patch);
  const dropped = new Set<string>();
  const typed = (patch: OptimisticPatch): OverlayPatch<A> | undefined => {
    switch (patch._tag) {
      case "Upsert":
        return Option.match(decode(patch.value), {
          onNone: () => undefined,
          onSome: (value) => ({ _tag: "Upsert", id: patch.id, value }),
        });
      case "Merge":
        return { _tag: "Merge", id: patch.id, fields: patch.fields };
      case "Delete":
        return { _tag: "Delete", id: patch.id };
    }
  };
  const inScope = (patch: OptimisticPatch) =>
    scope === undefined ||
    patch._tag === "Delete" ||
    patch.scope === undefined ||
    patch.scope === scope;
  return Atom.readable((get) => {
    const records = get(source);
    const pending = patchesFor(get(view), definition.kind)
      .filter(({ patch }) => inScope(patch))
      .flatMap(({ key, patch, appliedAtSeq, creates }) => {
        const change = typed(patch);
        return change === undefined ? [] : [{ key, change, appliedAtSeq, creates }];
      });
    if (pending.length === 0) return records;
    const seq = options.sourceSeq === undefined ? undefined : get(options.sourceSeq);
    const shownThrough = new Map<string, number>();
    pending.forEach(({ key, change, appliedAtSeq, creates }, order) => {
      if (
        appliedAtSeq !== null &&
        (dropped.has(key) ||
          (seq !== undefined && seq >= appliedAtSeq) ||
          observed(creates, records, change))
      ) {
        shownThrough.set(change.id, order);
      }
    });
    const out = [...records];
    let changed = false;
    for (const [order, { key, change, appliedAtSeq }] of pending.entries()) {
      if (dropped.has(key)) continue;
      if (appliedAtSeq !== null && order <= (shownThrough.get(change.id) ?? -1)) {
        dropped.add(key);
        continue;
      }
      const index = out.findIndex((record) => record.id === change.id);
      switch (change._tag) {
        case "Upsert":
          if (index === -1) out.push(change.value);
          else out[index] = change.value;
          changed = true;
          break;
        case "Merge": {
          const current = out[index];
          if (current === undefined) break;
          const encoded = Option.getOrUndefined(encode(current));
          if (!isRecord(encoded)) break;
          const merged = Option.getOrUndefined(decode({ ...encoded, ...change.fields }));
          if (merged === undefined) break;
          out[index] = merged;
          changed = true;
          break;
        }
        case "Delete":
          if (index === -1) break;
          out.splice(index, 1);
          changed = true;
          break;
      }
    }
    return changed ? out : records;
  });
};
