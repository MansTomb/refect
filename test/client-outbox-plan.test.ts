import { expect, test } from "bun:test";
import {
  entityRef,
  type MutationSettlement,
  type PendingMutation,
  type StoredOutboxEntry,
} from "../src/client/model";
import {
  isOpen,
  planOutbox,
  readyToSend,
  type OutboxRequest,
  type SettledRow,
} from "../src/client/outbox-plan";
import { ClientId, MutationId, ScopeId, SyncSeq } from "../src/protocol";
import { explore } from "./explore";

interface World {
  readonly written: ReadonlyArray<string>;
  readonly rows: ReadonlyArray<StoredOutboxEntry>;
  readonly inFlight: ReadonlyArray<string>;
  readonly server: Readonly<Record<string, "Applied" | "Rejected">>;
  readonly outcomes: ReadonlyArray<SettledRow>;
}

const thread = entityRef("thread", "t");
const copy = entityRef("thread", "copy");
const title = { dependsOn: [thread], coalesceKey: "title" };

const causality: Readonly<Record<string, Partial<PendingMutation>>> = {
  create: { creates: [thread], coalesceKey: "title" },
  rename: title,
  renameAgain: title,
  fork: { dependsOn: [thread], creates: [copy] },
  post: { dependsOn: [copy] },
  runAll: { after: "scope" },
  undeclared: {},
};
const creatorOf: Readonly<Record<string, string>> = {
  rename: "create",
  renameAgain: "create",
  fork: "create",
  post: "fork",
};
const writtenAfter: Readonly<Record<string, string>> = { ...creatorOf, renameAgain: "rename" };
const independent: Readonly<Record<string, ReadonlyArray<string>>> = {
  create: ["runAll"],
  rename: ["runAll", "post"],
  renameAgain: ["runAll", "post"],
  fork: ["runAll"],
  post: ["runAll", "create", "rename", "renameAgain"],
};

const mutationOf = (write: string): PendingMutation => ({
  envelope: {
    mutationId: MutationId.make(write),
    clientId: ClientId.make("tab"),
    kind: write,
    payload: null,
    createdAt: 0,
  },
  patches: [],
  scope: ScopeId.make("project"),
  ...causality[write],
});
const seq = SyncSeq.make(1);
const settlements: Readonly<Record<"Applied" | "Rejected", MutationSettlement>> = {
  Applied: { _tag: "Applied", syncSeq: seq },
  Rejected: { _tag: "Rejected", code: "refused", message: "" },
};

const isWaiting = ({ rows }: World, write: string) =>
  rows.some((row) => row.mutationId === write && isOpen(row));
const outcomeOf = ({ outcomes }: World, write: string) =>
  outcomes.find(({ mutationId }) => mutationId === write)?.settlement;
const mustFollow = ({ written }: World, write: string) =>
  written
    .slice(0, written.indexOf(write))
    .filter((earlier) => !independent[write]?.includes(earlier));
const isRefused = (world: World, write: string | undefined): boolean =>
  write !== undefined && (world.server[write] === "Rejected" || isRefused(world, creatorOf[write]));

const commit = (world: World, request: OutboxRequest): World => {
  const { rows, settled } = planOutbox(world.rows, request, 0, seq);
  const outcomes = [...world.outcomes, ...settled].toSorted((a, b) =>
    a.mutationId.localeCompare(b.mutationId),
  );
  const next = { ...world, rows, outcomes };
  return { ...next, inFlight: world.inFlight.filter((write) => isWaiting(next, write)) };
};

const leaderClaims = (world: World): World => {
  const isHeld = (id: string) => world.inFlight.includes(id);
  const claimed = readyToSend(world.rows.filter(isOpen), (row) => row.mutation, isHeld);
  const inFlight = [...world.inFlight, ...claimed.map((row) => row.mutationId)].toSorted();
  return { ...world, inFlight };
};

const actionsOn = (write: string) => {
  const mutation = mutationOf(write);
  const { mutationId } = mutation.envelope;
  const tabWrites = (world: World) => {
    const earlier = writtenAfter[write];
    if (world.written.includes(write)) return world;
    if (earlier !== undefined && !world.written.includes(earlier)) return world;
    const written = [...world.written, write];
    return commit({ ...world, written }, { ops: [{ _tag: "Put", mutation }] });
  };
  const leaderSends = (answer: "Applied" | "Rejected") => (world: World) => {
    if (!world.inFlight.includes(write)) return world;
    const next = commit(world, { ops: [{ _tag: "Send", mutationId }], coalesce: true });
    return isWaiting(next, write) ? { ...next, server: { [write]: answer, ...next.server } } : next;
  };
  const clientLearnsTheAnswer = (world: World) => {
    const answer = world.server[write];
    if (answer === undefined) return world;
    if (answer === "Rejected" && !world.inFlight.includes(write)) return world;
    const settlement = settlements[answer];
    const inFlight = world.inFlight.filter((other) => other !== write);
    const ops = [{ _tag: "Settle" as const, mutationId, settlement }];
    return commit({ ...world, inFlight }, { ops, coalesce: true });
  };
  return {
    [`a tab writes ${write}`]: tabWrites,
    [`the leader sends ${write} and the server applies it`]: leaderSends("Applied"),
    [`the leader sends ${write} and the server refuses it`]: leaderSends("Rejected"),
    [`the client learns the answer to ${write}`]: clientLearnsTheAnswer,
  };
};

const rules: Readonly<Record<string, (world: World) => boolean>> = {
  "a write stays stored until it settles": (world) =>
    world.written.every(
      (write) => outcomeOf(world, write) !== undefined || isWaiting(world, write),
    ),
  "a write settles once": ({ outcomes }) =>
    new Set(outcomes.map(({ mutationId }) => mutationId)).size === outcomes.length,
  "an outcome matches the server": (world) =>
    world.outcomes.every(({ mutationId, settlement: { _tag } }) => {
      if (_tag === "Applied") return world.server[mutationId] === "Applied";
      if (_tag !== "Rejected") return true;
      return world.server[mutationId] !== "Applied" && isRefused(world, mutationId);
    }),
  "no write is sent before one it must follow settles": (world) =>
    Object.keys(world.server).every((write) =>
      mustFollow(world, write).every((earlier) => outcomeOf(world, earlier) !== undefined),
    ),
  "a sent write is never superseded": (world) =>
    Object.keys(world.server).every((write) => outcomeOf(world, write)?._tag !== "Superseded"),
  "the created thread is never dropped": (world) =>
    outcomeOf(world, "create") === undefined || world.server["create"] !== undefined,
  "what the user wrote before a sent write is not postponed until after it": (world) =>
    Object.keys(world.server).every((write) =>
      mustFollow(world, write).every((earlier) => {
        const outcome = outcomeOf(world, earlier);
        if (outcome?._tag !== "Superseded") return true;
        return world.written.indexOf(outcome.by) <= world.written.indexOf(write);
      }),
    ),
  "nothing waits for a thread whose creation is known to be refused": ({ rows }) =>
    rows.every(
      ({ mutationId, state }) =>
        state._tag !== "Settled" ||
        state.settlement._tag !== "Rejected" ||
        !rows.some((row) => isOpen(row) && creatorOf[row.mutationId] === mutationId),
    ),
};

test.each([
  [["create", "rename", "renameAgain", "runAll"]],
  [["create", "rename", "renameAgain", "fork"]],
  [["create", "rename", "renameAgain", "undeclared"]],
  [["create", "fork", "post", "runAll"]],
])("no order of events breaks the outbox for %j", (writes) => {
  const states = explore<World>({
    initial: { written: [], rows: [], inFlight: [], server: {}, outcomes: [] },
    actions: {
      "the leader reloads the outbox": (world) => commit(world, { coalesce: true }),
      "the leader forgets old settled writes": (world) =>
        commit(world, { coalesce: true, expireBefore: 0 }),
      "the leader claims the ready writes": leaderClaims,
      "the leader tab closes": (world) => ({ ...world, inFlight: [] }),
      ...Object.fromEntries(writes.flatMap((write) => Object.entries(actionsOn(write)))),
    },
    rules,
    canFinish: (world) => world.written.every((write) => outcomeOf(world, write) !== undefined),
  });
  expect(states).toBeGreaterThan(1_000);
});
