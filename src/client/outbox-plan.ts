import type { MutationId, SyncSeq } from "../protocol";
import {
  mutationBytes,
  refKey,
  tabProtocol,
  type MutationSettlement,
  type PendingMutation,
  type StoredOutboxEntry,
} from "./model";

export type OutboxOp =
  | { readonly _tag: "Put"; readonly mutation: PendingMutation }
  | { readonly _tag: "Send"; readonly mutationId: MutationId }
  | {
      readonly _tag: "Settle";
      readonly mutationId: MutationId;
      readonly settlement: MutationSettlement;
    };

export interface OutboxRequest {
  readonly ops?: ReadonlyArray<OutboxOp>;
  readonly coalesce?: boolean;
  readonly expireBefore?: number;
  readonly caughtUpSeq?: SyncSeq;
}

export interface SettledRow {
  readonly mutationId: MutationId;
  readonly settlement: MutationSettlement;
}

export interface OutboxPlan {
  readonly rows: ReadonlyArray<StoredOutboxEntry>;
  readonly puts: ReadonlyArray<StoredOutboxEntry>;
  readonly deletes: ReadonlyArray<MutationId>;
  readonly settled: ReadonlyArray<SettledRow>;
}

const sameScope = (a: PendingMutation, b: PendingMutation): boolean =>
  a.scope === undefined || b.scope === undefined || a.scope === b.scope;

const refsOf = (mutation: PendingMutation): ReadonlyArray<string> =>
  [...(mutation.creates ?? []), ...(mutation.dependsOn ?? [])].map(refKey);

const waitsForScope = (mutation: PendingMutation): boolean =>
  mutation.after === "scope" || refsOf(mutation).length === 0;

const holdsScope = (mutation: PendingMutation): boolean =>
  mutation.after !== "scope" && refsOf(mutation).length === 0;

export const blocks = (earlier: PendingMutation, later: PendingMutation): boolean => {
  if (sameScope(earlier, later) && (waitsForScope(later) || holdsScope(earlier))) {
    return true;
  }
  const laterRefs = new Set(refsOf(later));
  return refsOf(earlier).some((key) => laterRefs.has(key));
};

export const isReadable = (row: StoredOutboxEntry): boolean => (row.protocol ?? 0) <= tabProtocol;

export const isOpen = (row: StoredOutboxEntry): boolean => row.state._tag !== "Settled";

export const byOrder = (a: StoredOutboxEntry, b: StoredOutboxEntry): number => a.order - b.order;

const rejectionOf = (settlement: MutationSettlement) =>
  settlement._tag === "Rejected" && settlement.causedBy === undefined ? settlement : undefined;

export const dependentsOf = <A>(
  items: ReadonlyArray<A>,
  root: A,
  mutationOf: (item: A) => PendingMutation,
): ReadonlyArray<A> => {
  const reached = new Set((mutationOf(root).creates ?? []).map(refKey));
  const found = new Set<A>();
  let grew = reached.size > 0;
  while (grew) {
    grew = false;
    for (const item of items) {
      if (item === root || found.has(item)) continue;
      const mutation = mutationOf(item);
      if (!(mutation.dependsOn ?? []).some((ref) => reached.has(refKey(ref)))) continue;
      found.add(item);
      grew = true;
      for (const ref of mutation.creates ?? []) reached.add(refKey(ref));
    }
  }
  return items.filter((item) => found.has(item));
};

export const readyToSend = <A>(
  unanswered: ReadonlyArray<A>,
  mutationOf: (item: A) => PendingMutation,
  isHeld: (mutationId: MutationId) => boolean,
): ReadonlyArray<A> =>
  unanswered.filter((candidate, index) => {
    const mutation = mutationOf(candidate);
    return (
      !isHeld(mutation.envelope.mutationId) &&
      !unanswered.slice(0, index).some((earlier) => blocks(mutationOf(earlier), mutation))
    );
  });

const refusedCreation = (
  rows: ReadonlyArray<StoredOutboxEntry>,
  mutation: PendingMutation,
): MutationSettlement | undefined => {
  const refused = new Map<string, MutationSettlement>();
  for (const row of rows) {
    if (row.state._tag !== "Settled" || row.state.settlement._tag !== "Rejected") continue;
    const { code, message, causedBy } = row.state.settlement;
    for (const ref of row.mutation.creates ?? []) {
      refused.set(refKey(ref), {
        _tag: "Rejected",
        code,
        message,
        causedBy: causedBy ?? row.mutationId,
      });
    }
  }
  for (const ref of mutation.dependsOn ?? []) {
    const settlement = refused.get(refKey(ref));
    if (settlement !== undefined) return settlement;
  }
  return undefined;
};

const coalesceTarget = (
  rows: ReadonlyArray<StoredOutboxEntry>,
  replacement: StoredOutboxEntry,
): StoredOutboxEntry | undefined => {
  const key = replacement.mutation.coalesceKey;
  if (key === undefined) return undefined;
  const before = rows.filter((row) => row.order < replacement.order && isOpen(row));
  const index = before.findLastIndex((row) => row.mutation.coalesceKey === key);
  const target = before[index];
  if (target === undefined || target.state._tag !== "Queued") return undefined;
  const recreated = new Set((replacement.mutation.creates ?? []).map(refKey));
  if ((target.mutation.creates ?? []).some((ref) => !recreated.has(refKey(ref)))) return undefined;
  const crossesCausalWrite = before
    .slice(index + 1)
    .some(
      (between) =>
        blocks(target.mutation, between.mutation) || blocks(between.mutation, replacement.mutation),
    );
  return crossesCausalWrite ? undefined : target;
};

const expires = (
  row: StoredOutboxEntry,
  expireBefore: number,
  caughtUpSeq: SyncSeq | undefined,
): boolean => {
  if (row.state._tag !== "Settled" || row.state.at > expireBefore) return false;
  const { settlement } = row.state;
  return (
    settlement._tag !== "Applied" ||
    (caughtUpSeq !== undefined && settlement.syncSeq <= caughtUpSeq)
  );
};

const laterSeq = (a: SyncSeq | undefined, b: SyncSeq | undefined): SyncSeq | undefined =>
  a === undefined ? b : b === undefined || a >= b ? a : b;

export const planOutbox = (
  stored: ReadonlyArray<StoredOutboxEntry>,
  request: OutboxRequest,
  now: number,
  checkpoint?: SyncSeq,
): OutboxPlan => {
  const rows = new Map(stored.filter(isReadable).map((row) => [row.mutationId, row]));
  const written = new Map<MutationId, StoredOutboxEntry>();
  const settled: Array<SettledRow> = [];
  let order = Math.max(-1, ...stored.map((row) => row.order));
  const sorted = () => Array.from(rows.values()).toSorted(byOrder);
  const write = (row: StoredOutboxEntry) => {
    rows.set(row.mutationId, row);
    written.set(row.mutationId, row);
  };
  const settle = (row: StoredOutboxEntry, settlement: MutationSettlement) => {
    write({ ...row, state: { _tag: "Settled", settlement, at: now } });
    settled.push({ mutationId: row.mutationId, settlement });
  };

  for (const op of request.ops ?? []) {
    switch (op._tag) {
      case "Put": {
        const mutationId = op.mutation.envelope.mutationId;
        if (rows.has(mutationId)) break;
        order += 1;
        const row: StoredOutboxEntry = {
          mutationId,
          order,
          bytes: mutationBytes(op.mutation),
          mutation: op.mutation,
          state: { _tag: "Queued" },
          protocol: tabProtocol,
        };
        const refused = refusedCreation(sorted(), op.mutation);
        if (refused === undefined) write(row);
        else settle(row, refused);
        break;
      }
      case "Send": {
        const row = rows.get(op.mutationId);
        if (row?.state._tag === "Queued") write({ ...row, state: { _tag: "Sent" } });
        break;
      }
      case "Settle": {
        const row = rows.get(op.mutationId);
        if (row === undefined || !isOpen(row)) break;
        settle(row, op.settlement);
        const rejection = rejectionOf(op.settlement);
        if (rejection === undefined) break;
        const open = sorted().filter(isOpen);
        for (const dependent of dependentsOf(open, row, (candidate) => candidate.mutation)) {
          settle(dependent, {
            _tag: "Rejected",
            code: rejection.code,
            message: rejection.message,
            causedBy: row.mutationId,
          });
        }
        break;
      }
    }
  }

  if (request.coalesce === true) {
    for (const replacement of sorted()) {
      if (!isOpen(replacement)) continue;
      const target = coalesceTarget(sorted(), replacement);
      if (target !== undefined) {
        settle(target, { _tag: "Superseded", by: replacement.mutationId });
      }
    }
  }

  const deletes: Array<MutationId> = [];
  const expireBefore = request.expireBefore;
  if (expireBefore !== undefined) {
    const caughtUpSeq = laterSeq(checkpoint, request.caughtUpSeq);
    for (const row of sorted()) {
      if (!expires(row, expireBefore, caughtUpSeq)) continue;
      rows.delete(row.mutationId);
      written.delete(row.mutationId);
      if (stored.some((existing) => existing.mutationId === row.mutationId)) {
        deletes.push(row.mutationId);
      }
    }
  }

  return { rows: sorted(), puts: Array.from(written.values()), deletes, settled };
};
