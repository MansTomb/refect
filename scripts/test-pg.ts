import { spawnSync } from "node:child_process";

const container = process.env["REFECT_PG_CONTAINER"] ?? "agent-test-refect-pg";
const image = process.env["REFECT_PG_IMAGE"] ?? "postgres:17-alpine";
const password = "refect";

const run = (command: string, args: ReadonlyArray<string>) =>
  spawnSync(command, args, { stdio: ["ignore", "pipe", "pipe"], encoding: "utf8" });

const docker = (...args: ReadonlyArray<string>) => {
  const result = run("docker", args);
  if (result.status !== 0) throw new Error(`docker ${args.join(" ")} failed: ${result.stderr}`);
  return result.stdout.trim();
};

const waitForPostgres = async () => {
  for (let attempt = 0; attempt < 60; attempt++) {
    const probe = run("docker", [
      "exec",
      container,
      "psql",
      "-h",
      "127.0.0.1",
      "-U",
      "postgres",
      "-tAc",
      "SELECT 1",
    ]);
    if (probe.status === 0 && probe.stdout.trim() === "1") return;
    await Bun.sleep(500);
  }
  throw new Error(`${container} did not accept connections`);
};

const removeContainer = () => run("docker", ["rm", "-f", container]);

const existingUrl = process.env["REFECT_TEST_PG_URL"];

const main = async () => {
  if (existingUrl !== undefined && existingUrl !== "") {
    return spawnSync("bun", ["test", ...process.argv.slice(2)], { stdio: "inherit" }).status ?? 1;
  }
  removeContainer();
  docker(
    "run",
    "-d",
    "--name",
    container,
    "-e",
    `POSTGRES_PASSWORD=${password}`,
    "-p",
    "127.0.0.1::5432",
    image,
  );
  try {
    await waitForPostgres();
    const port = docker("port", container, "5432/tcp").split("\n")[0]?.split(":").at(-1);
    if (port === undefined) throw new Error(`${container} has no published port`);
    const url = `postgres://postgres:${password}@127.0.0.1:${port}/postgres`;
    return (
      spawnSync("bun", ["test", ...process.argv.slice(2)], {
        stdio: "inherit",
        env: { ...process.env, REFECT_TEST_PG_URL: url },
      }).status ?? 1
    );
  } finally {
    removeContainer();
  }
};

process.exit(await main());
