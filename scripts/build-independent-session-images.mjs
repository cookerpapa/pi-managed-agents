import { independentSessionImages } from "./lib/independent-session-images.mjs";
// Copy the runtime import closure over the maintained dependency images. No
// host node_modules, deployment files, credentials or test programs enter the context.
import { mkdtemp, cp, rm, mkdir, writeFile, readFile } from "node:fs/promises";
import { join, dirname, resolve } from "node:path";
import { tmpdir } from "node:os";
import { createHash } from "node:crypto";
import { runtimeSourceClosure } from "./lib/role-source-closure.mjs";
import { execFileSync } from "node:child_process";
const root = process.cwd();
const tag = process.argv[2];
if (!/^[a-z0-9][a-z0-9_.-]{0,90}$/.test(tag ?? "")) throw Error("Specify an image tag");
const control = process.env.PI_CLOUD_SEGMENT_CONTROL_BASE_IMAGE,
  worker = process.env.PI_CLOUD_SEGMENT_WORKER_BASE_IMAGE;
if (!control || !worker) throw Error("Specify the maintained control-plane and Worker base images");
const commit = execFileSync("git", ["rev-parse", "HEAD"], { encoding: "utf8" }).trim();
const dirty = !!execFileSync("git", ["status", "--porcelain"], { encoding: "utf8" }).trim();
const revision = commit + (dirty ? "-dirty" : "");
const lock = JSON.parse(await readFile("package-lock.json", "utf8"));
const verified = new Set();
const nativePatch =
  "scripts/experiments/minimal-session-storage/native-queues/kafka-javascript-1.10.1.patch";
const nativeDockerfile = "scripts/projector-kafka-native.Dockerfile";
const retiredSources = [
  "packages/control-plane/src/independent-session-subagents-main.mjs",
  "packages/control-plane/src/workspace-tool-admission.ts",
  "scripts/experiments/minimal-session-storage/seal-observer.mjs",
  "scripts/experiments/minimal-session-storage/historical-session-fixture.mjs",
  "scripts/experiments/minimal-session-storage/historical-workspace-admission.ts",
];
for (const [role, family, entry, assets] of independentSessionImages) {
  const base = family === "worker" ? worker : control;
  const out = await mkdtemp(join(tmpdir(), "pma-role-"));
  try {
    const result = await runtimeSourceClosure(root, entry);
    if (!verified.has(base)) {
      const deps = [
        "@earendil-works/pi-durable",
        "@earendil-works/pi-ai",
        "@confluentinc/kafka-javascript",
        "tar",
        "ws",
        ...(family === "control" ? ["@earendil-works/pi-mcp", "cross-spawn"] : []),
        "pg",
        "tsx",
      ];
      const installed = JSON.parse(
        execFileSync(
          "docker",
          [
            "run",
            "--rm",
            "--entrypoint",
            "node",
            base,
            "-e",
            "console.log(JSON.stringify(process.argv.slice(1).map(n=>require('/app/node_modules/'+n+'/package.json').version)))",
            ...deps,
          ],
          { encoding: "utf8" },
        ),
      );
      for (const [i, n] of deps.entries())
        if (installed[i] !== lock.packages["node_modules/" + n]?.version)
          throw Error("Base image dependency differs from lockfile: " + n);
      verified.add(base);
    }
    const files = new Set([
      ...Object.keys(result.metafile.inputs),
      ...assets,
      "package.json",
      "tsconfig.base.json",
      "deploy/helm/pi-cloud-platform/files/model-catalog.json",
    ]);
    for (const path of retiredSources)
      if (files.has(path))
        throw Error("Retired dispatch source is reachable by " + role + ": " + path);
    for (const path of [...files]) {
      if (path.startsWith("..") || path.startsWith("/") || path.includes("node_modules/"))
        throw Error("Non-workspace role source: " + path);
      if (path.startsWith("packages/"))
        files.add(path.split("/").slice(0, 2).join("/") + "/package.json");
      if (
        path.includes("/test/") ||
        path.includes("faux") ||
        path.endsWith("/fixture.mjs") ||
        path.endsWith(".spec.mjs")
      )
        throw Error("Test dependency in role: " + path);
      if (role === "worker" && path.startsWith("packages/control-plane/"))
        throw Error("Worker imported the control plane: " + path);
    }
    const digest = createHash("sha256");
    for (const path of [...files].sort()) {
      digest
        .update(path + "\0")
        .update(await readFile(path))
        .update("\0");
      const dest = join(out, "src", path);
      await mkdir(dirname(dest), { recursive: true });
      await cp(resolve(root, path), dest);
    }
    let dockerBase = "ARG BASE\nFROM ${BASE}";
    if (role === "projector") {
      const patch = await readFile(nativePatch);
      dockerBase = (await readFile(nativeDockerfile, "utf8")).trimEnd();
      digest.update(nativePatch).update(patch).update(nativeDockerfile).update(dockerBase);
      await writeFile(join(out, "kafka-partition-queues.patch"), patch);
    }
    const version = execFileSync("docker", ["image", "inspect", base, "--format", "{{.Id}}"], {
      encoding: "utf8",
    }).trim();
    const baseUser = execFileSync(
      "docker",
      ["image", "inspect", base, "--format", "{{.Config.User}}"],
      {
        encoding: "utf8",
      },
    ).trim();
    await writeFile(
      join(out, "Dockerfile"),
      [
        dockerBase,
        "WORKDIR /app",
        // Earlier bases can carry source outside the current role closure.
        ...(baseUser ? ["USER 0"] : []),
        "RUN " + JSON.stringify(["rm", "-f", ...retiredSources.map((path) => "/app/" + path)]),
        ...(baseUser ? ["USER " + baseUser] : []),
        "COPY src /app",
        "LABEL org.opencontainers.image.revision=" +
          revision +
          " org.opencontainers.image.base.digest=" +
          version +
          " io.pi-managed-agents.source-sha256=" +
          digest.digest("hex"),
        "CMD " + JSON.stringify(["/app/" + entry]),
        "",
      ].join("\n"),
    );
    execFileSync(
      "docker",
      [
        "build",
        "--build-arg",
        "BASE=" + base,
        "-t",
        "pi-managed-agents/segment-" + role + ":" + tag,
        out,
      ],
      { stdio: "inherit" },
    );
  } finally {
    await rm(out, { recursive: true, force: true });
  }
}

const webBase = process.env.PI_CLOUD_SEGMENT_WEB_BASE_IMAGE;
if (webBase) {
  execFileSync("npm", ["run", "build", "--workspace", "@pi-cloud/web-ui"], { stdio: "inherit" });
  const out = await mkdtemp(join(tmpdir(), "pma-web-"));
  try {
    await cp("packages/web-ui/dist", join(out, "dist"), { recursive: true });
    await cp("packages/web-ui/Caddyfile", join(out, "Caddyfile"));
    await writeFile(
      join(out, "Dockerfile"),
      "ARG BASE\nFROM ${BASE}\nCOPY Caddyfile /etc/caddy/Caddyfile\nCOPY dist /srv\nLABEL org.opencontainers.image.revision=" +
        revision +
        "\n",
    );
    execFileSync(
      "docker",
      [
        "build",
        "--build-arg",
        "BASE=" + webBase,
        "-t",
        "pi-managed-agents/segment-web:" + tag,
        out,
      ],
      { stdio: "inherit" },
    );
  } finally {
    await rm(out, { recursive: true, force: true });
  }
}
