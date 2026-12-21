interface Visited<S> {
  readonly state: S;
  readonly path: ReadonlyArray<string>;
  readonly reachedFrom: Array<Visited<S>>;
}

const keys = new WeakMap<object, string>();

const keyOf = (value: unknown): string => {
  if (typeof value !== "object" || value === null) {
    const isJson = typeof value === "number" ? Number.isFinite(value) : value !== undefined;
    const key: string | undefined = isJson ? JSON.stringify(value) : undefined;
    if (key === undefined) throw new Error(`A state must be JSON data, found ${String(value)}`);
    return key;
  }
  const known = keys.get(value);
  if (known !== undefined) return known;
  if (!Array.isArray(value) && Object.getPrototypeOf(value) !== Object.prototype) {
    throw new Error(`A state must be JSON data, found ${String(value)}`);
  }
  const fields = Object.entries(value).filter(([, field]) => field !== undefined);
  const key = Array.isArray(value)
    ? `[${Array.from(value, keyOf).join()}]`
    : `{${fields
        .map(([name, field]) => `${JSON.stringify(name)}:${keyOf(field)}`)
        .toSorted()
        .join()}}`;
  keys.set(Object.freeze(value), key);
  return key;
};

export const explore = <S>(options: {
  readonly initial: S;
  readonly actions: Readonly<Record<string, (state: S) => S>>;
  readonly rules: Readonly<Record<string, (state: S) => boolean>>;
  readonly canFinish?: (state: S) => boolean;
  readonly limit?: number;
}): number => {
  const { initial, canFinish, limit = 100_000 } = options;
  const actions = Object.entries(options.actions);
  const rules = Object.entries(options.rules);
  const visited = new Map<string, Visited<S>>();
  const fail = (problem: string, { path }: Visited<S>) => {
    throw new Error(`${problem} after: ${path.join(" -> ") || "nothing, it is the initial state"}`);
  };
  const visit = (state: S, action: string, from?: Visited<S>) => {
    const key = keyOf(state);
    const known = visited.get(key);
    const entry = known ?? { state, path: from ? [...from.path, action] : [], reachedFrom: [] };
    if (from !== undefined && from !== entry) entry.reachedFrom.push(from);
    if (known !== undefined) return;
    visited.set(key, entry);
    for (const [rule, holds] of rules) {
      if (!holds(state)) fail(`Broken rule "${rule}"`, entry);
    }
    if (visited.size > limit) fail(`More than ${limit} states`, entry);
  };

  visit(initial, "");
  for (const entry of visited.values()) {
    for (const [name, act] of actions) visit(act(entry.state), name, entry);
  }
  if (visited.size < 2) throw new Error("No action changes the initial state");
  if (canFinish !== undefined) {
    const finishing = new Set([...visited.values()].filter(({ state }) => canFinish(state)));
    for (const { reachedFrom } of finishing) for (const from of reachedFrom) finishing.add(from);
    for (const entry of visited.values()) if (!finishing.has(entry)) fail("Cannot finish", entry);
  }
  return visited.size;
};
