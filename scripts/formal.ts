import { spawnSync } from "node:child_process";

const args = ["test/formal/outbox.tla.ts", "-noGenerateSpecTE", "-workers", "1"];
const result = spawnSync("npx", ["-y", "tla@0.0.24", ...args], {
  encoding: "utf8",
  maxBuffer: 64 * 1024 * 1024,
});
const output = `${result.stdout}${result.stderr}`;
process.stdout.write(output);

const explored = /([\d,]+) distinct states found, 0 states left on queue\./.exec(output)?.[1];
const narrowed = /^tla-ts (?!prepares )/m.test(output);
const passed = result.status === 0 && !narrowed && Number(explored?.replaceAll(",", "")) >= 2;

if (!passed) process.stdout.write("formal: the model was not fully checked\n");
process.exit(passed ? 0 : result.status || 1);
