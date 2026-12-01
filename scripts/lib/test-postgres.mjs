import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { Pool } from "pg";

const execute = promisify(execFile);
const IMAGE = "postgres@sha256:ef257d85f76e48da1c64832459b59fcaba1a4dac97bf5d7450c77753542eee94";

/** Existing integration URLs are caller-owned test infrastructure. Otherwise
 * use a disposable official PG container, with no host mounts or production data. */
export async function testPostgres(
  environment = process.env,
  { crashable = false, standby = false, statementStats = false } = {},
) {
  if (statementStats && (standby || crashable))
    throw Error("Statement profiling requires the standalone fixture");
  if ((standby || crashable || statementStats) && environment.PI_CLOUD_POSTGRES_INTEGRATION_URL)
    throw new Error("This test requires its own disposable PostgreSQL instance");
  if (environment.PI_CLOUD_POSTGRES_INTEGRATION_URL)
    return { url: environment.PI_CLOUD_POSTGRES_INTEGRATION_URL, async close() {} };
  const name = `pi-cloud-test-pg-${randomUUID()}`;
  const data = "/var/lib/postgresql/data/pma-crash-study";
  // Keep the test container and its loopback port alive across an immediate
  // postmaster shutdown. The server and data directory belong to this fixture.
  const bootstrap = `set -eu
install -d -m 0700 -o postgres -g postgres ${data}
gosu postgres initdb -D ${data} -A trust --no-locale >/dev/null
echo 'host all all all trust' >>${data}/pg_hba.conf
cat >>${data}/postgresql.conf <<'CONF'
listen_addresses='*'
fsync=on
synchronous_commit=on
wal_writer_delay='5s'
CONF
gosu postgres pg_ctl -D ${data} -l /tmp/pma-fault-postgres.log -w start >/dev/null
exec sleep infinity`;
  let replica;
  let started = false,
    closed = false;
  const close = async () => {
    if (!started || closed) return;
    try {
      if (replica) {
        await replica.close();
        replica = undefined;
      }
    } finally {
      await execute("docker", ["stop", "--timeout=10", name], { timeout: 30000 }).catch((error) => {
        if (!/No such container/i.test(error.stderr ?? "")) throw error;
      });
      closed = true;
    }
  };
  try {
    await execute(
      "docker",
      [
        "run",
        "--detach",
        "--rm",
        "--name",
        name,
        "--memory=768m",
        "--cpus=2",
        "--publish",
        "127.0.0.1::5432",
        "--env",
        "POSTGRES_HOST_AUTH_METHOD=trust",
        IMAGE,
        ...(crashable ? ["sh", "-c", bootstrap] : []),
        ...(statementStats
          ? [
              "postgres",
              "-c",
              "shared_preload_libraries=pg_stat_statements",
              "-c",
              "pg_stat_statements.track=all",
              "-c",
              "pg_stat_statements.track_planning=on",
              "-c",
              "track_io_timing=on",
              "-c",
              "track_wal_io_timing=on",
            ]
          : []),
      ],
      { timeout: 300000 },
    );
    started = true;
    const { stdout } = await execute("docker", ["port", name, "5432/tcp"]);
    const port = /^127\.0\.0\.1:(\d+)\s*$/.exec(stdout)?.[1];
    if (!port) throw new Error("Test PostgreSQL has no loopback port");
    const url = `postgresql://postgres@127.0.0.1:${port}/postgres`;
    const pool = new Pool({ connectionString: url, max: 1, connectionTimeoutMillis: 1000 });
    pool.on("error", () => {});
    try {
      const deadline = performance.now() + 30000;
      for (;;) {
        try {
          await pool.query("select 1");
          break;
        } catch {
          if (performance.now() >= deadline)
            throw new Error("Test PostgreSQL did not become ready");
        }
        await delay(100);
      }
    } finally {
      await pool.end();
    }
    const control = async (action) => {
      if (!crashable || !started || closed) throw new Error("Unowned database restart");
      await execute(
        "docker",
        [
          "exec",
          "--user",
          "postgres",
          name,
          "pg_ctl",
          "-D",
          data,
          "-w",
          "-t",
          "30",
          ...(action === "stop"
            ? ["-m", "immediate", "stop"]
            : ["-l", "/tmp/pma-fault-postgres.log", "start"]),
        ],
        { timeout: 35000 },
      );
    };
    if (standby) {
      const { startTestStandby } = await import("./test-postgres-standby.mjs");
      replica = await startTestStandby(name, url, IMAGE);
    }
    return {
      url,
      ...(replica ? { standbyUrl: replica.url, stopStandby: replica.stop } : {}),
      close,
      async missingRelationErrors(relations) {
        const { stdout, stderr } = await execute("docker", ["logs", name], {
          maxBuffer: 32 * 1024 * 1024,
        });
        return (stdout + "\n" + stderr)
          .split("\n")
          .filter((line) =>
            relations.some((relation) =>
              line.includes('ERROR:  relation "' + relation + '" does not exist'),
            ),
          ).length;
      },
      async durationTimeline() {
        const { stdout, stderr } = await execute("docker", ["logs", name], {
          maxBuffer: 32 * 1024 * 1024,
        });
        const timelines = new Map();
        // Only duration and backend PID are exported, never SQL or parameters.
        for (const line of (stdout + "\n" + stderr).split("\n")) {
          const match =
            /^(\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d\.\d+) UTC \[(\d+)\] LOG:\s+duration: ([0-9.]+) ms$/.exec(
              line,
            );
          if (!match) continue;
          const pid = Number(match[3]);
          if (!timelines.has(pid)) timelines.set(pid, []);
          // PG log timestamps have millisecond resolution. Use the bin midpoint.
          timelines.get(pid).push({
            end: Date.parse(match[1] + "T" + match[2] + "Z") + 0.5,
            duration: Number(match[4]),
          });
        }
        return timelines;
      },
      async setCpuLimit(cpus) {
        if (!started || closed || !Number.isInteger(cpus) || cpus < 1 || cpus > 4)
          throw new Error("Invalid disposable PG CPU limit");
        await execute("docker", ["update", "--cpus", String(cpus), name]);
      },
      ...(crashable ? { crash: () => control("stop"), restart: () => control("start") } : {}),
    };
  } catch (error) {
    await close();
    throw new Error(
      "PostgreSQL integration fixture failed; start Docker or supply an isolated PI_CLOUD_POSTGRES_INTEGRATION_URL",
      { cause: error },
    );
  }
}
