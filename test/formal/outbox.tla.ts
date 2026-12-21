import type { MutationId, ScopeId, SyncSeq } from "../../src/protocol";
import type { PendingMutation, StoredOutboxEntry } from "../../src/client/model";
import { isOpen, planOutbox, readyToSend, type OutboxOp } from "../../src/client/outbox-plan";

type Write = "create" | "rename" | "renameAgain" | "runAll";
type State = "Queued" | "Sent" | "Applied" | "Rejected" | "Superseded";

let stored: ReadonlyArray<{ readonly write: Write; readonly state: State }> = [];
let written: ReadonlyArray<Write> = [];
let inFlight: ReadonlyArray<Write> = [];
let sent: ReadonlyArray<Write> = [];
let applied: ReadonlyArray<Write> = [];
let refused: ReadonlyArray<Write> = [];
let outcomes: ReadonlyArray<{ readonly write: Write; readonly outcome: string }> = [];
let sentTooEarly = false;

const thread = { entity: "thread", id: "t" };
const scope = "project" as ScopeId;
const onThread = { scope, dependsOn: [thread], coalesceKey: "title" };
const causality = {
  create: { scope, creates: [thread], coalesceKey: "title" },
  rename: onThread,
  renameAgain: onThread,
  runAll: { scope, after: "scope" as const },
};
const idOf = (write: Write) => write as string as MutationId;
const mutationOf = (write: Write): PendingMutation => ({
  envelope: {
    mutationId: idOf(write),
    clientId: "tab" as PendingMutation["envelope"]["clientId"],
    kind: write,
    payload: null,
    createdAt: 0,
  },
  patches: [],
  ...causality[write],
});

const settlements = {
  Applied: { _tag: "Applied", syncSeq: 1 as SyncSeq },
  Rejected: { _tag: "Rejected", code: "refused", message: "" },
  Superseded: { _tag: "Superseded", by: idOf("rename") },
} as const;
const rows = (): ReadonlyArray<StoredOutboxEntry> =>
  stored.map(({ write, state }, order) => ({
    mutationId: idOf(write),
    order,
    bytes: 0,
    mutation: mutationOf(write),
    state:
      state === "Queued" || state === "Sent"
        ? { _tag: state }
        : { _tag: "Settled", settlement: settlements[state], at: 0 },
  }));

const isStored = (write: Write) =>
  stored.some((row) => row.write === write && (row.state === "Queued" || row.state === "Sent"));
const outcomeOf = (write: Write) => outcomes.find((known) => known.write === write)?.outcome;
const answered = (write: Write) => applied.includes(write) || refused.includes(write);

const commit = (ops: ReadonlyArray<OutboxOp>, coalesce = true, expireBefore = -1) => {
  const plan = planOutbox(rows(), { ops, coalesce, expireBefore }, 0, 1 as SyncSeq);
  stored = plan.rows.map((row) => ({
    write: row.mutationId as string as Write,
    state: row.state._tag === "Settled" ? (row.state.settlement._tag as State) : row.state._tag,
  }));
  const settled = plan.settled.map(({ mutationId, settlement }) => ({
    write: mutationId as string as Write,
    outcome: settlement._tag,
  }));
  outcomes = [...outcomes, ...settled].toSorted(
    (a, b) => written.indexOf(a.write) - written.indexOf(b.write),
  );
  inFlight = inFlight.filter(isStored);
};

export const tabWrites = (write: Write) => {
  if (written.includes(write)) return;
  if (write !== "create" && !written.includes("create")) return;
  if (write === "renameAgain" && !written.includes("rename")) return;
  written = [...written, write];
  commit([{ _tag: "Put", mutation: mutationOf(write) }], false);
};

export const leaderReloads = (settledRowsAreOld: boolean) =>
  commit([], true, settledRowsAreOld ? 0 : -1);

export const leaderClaims = () => {
  const claimed = readyToSend(
    rows().filter(isOpen),
    (row) => row.mutation,
    (id) => inFlight.some((write) => idOf(write) === id),
  ).map((row) => row.mutationId as string as Write);
  inFlight = [...inFlight, ...claimed].toSorted();
};

export const leaderSends = (write: Write) => {
  if (!inFlight.includes(write)) return;
  commit([{ _tag: "Send", mutationId: idOf(write) }]);
  if (!isStored(write) || sent.includes(write)) return;
  const earlier = written.slice(0, written.indexOf(write));
  const needed = write === "runAll" ? earlier : earlier.filter((other) => other !== "runAll");
  if (needed.some((other) => outcomeOf(other) === undefined)) sentTooEarly = true;
  sent = [...sent, write].toSorted();
};

export const serverAnswers = (write: Write, accepts: boolean) => {
  if (!sent.includes(write) || answered(write)) return;
  if (!accepts && write !== "create") return;
  if (accepts) applied = [...applied, write].toSorted();
  else refused = [write];
};

export const clientLearnsTheAnswer = (write: Write) => {
  if (!answered(write) || !(inFlight.includes(write) || applied.includes(write))) return;
  inFlight = inFlight.filter((other) => other !== write);
  const settlement = settlements[applied.includes(write) ? "Applied" : "Rejected"];
  commit([{ _tag: "Settle", mutationId: idOf(write), settlement }]);
};

export const leaderTabCloses = () => {
  inFlight = [];
};

export const aWriteStaysStoredUntilItSettles = () =>
  written.every((write) => outcomeOf(write) !== undefined || isStored(write));

export const aWriteSettlesOnce = () =>
  new Set(outcomes.map(({ write }) => write)).size === outcomes.length;

export const anOutcomeMatchesTheServer = () =>
  outcomes.every(({ write, outcome }) => {
    if (outcome === "Applied") return applied.includes(write);
    if (outcome !== "Rejected") return true;
    const creationRefused = write !== "runAll" && refused.includes("create");
    return !applied.includes(write) && (refused.includes(write) || creationRefused);
  });

export const noWriteIsSentBeforeOneItDependsOnSettles = () => !sentTooEarly;

export const aSentWriteIsNeverSuperseded = () =>
  sent.every((write) => outcomeOf(write) !== "Superseded");

export const theCreatedThreadIsNeverDropped = () =>
  outcomeOf("create") === undefined || answered("create");
