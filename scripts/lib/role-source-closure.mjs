import { independentSessionImages } from "./independent-session-images.mjs";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname } from "node:path";
import { build, version as esbuildVersion } from "esbuild";

const require = createRequire(import.meta.url);
const entries = {
  worker: "packages/supervisor-host/src/main.ts",
  sessionApi: "packages/control-plane/src/session-api-main.ts",
  subagentExecutor: "packages/control-plane/src/subagent-executor-main.ts",
  sessionRuntime: "packages/control-plane/src/session-runtime-main.ts",
  management: "packages/control-plane/src/main.ts",
  toolHost: "packages/control-plane/src/tool-host-main.ts",
  metering: "packages/accounting/src/main.ts",
  completion: "packages/cube-completion/src/main.ts",
  volumeGateway: "packages/sandbox-control/src/workspace-volume-gateway-main.ts",
  android: "packages/android-executor/src/main.ts",
  boxlite: "packages/boxlite-node/src/main.ts",
};

export async function runtimeSourceClosure(root, entry) {
  return build({
    absWorkingDir: root,
    entryPoints: [entry],
    bundle: true,
    platform: "node",
    format: "esm",
    packages: "external",
    write: false,
    metafile: true,
    logLevel: "silent",
    plugins: [
      {
        name: "inspect-workspace-source",
        setup(builder) {
          builder.onResolve({ filter: /^@pi-cloud\// }, (args) => ({
            path: require.resolve(args.path, { paths: [dirname(args.importer)] }),
          }));
        },
      },
    ],
  });
}

/** This inspects runtime imports, including statically resolvable dynamic imports.
 * It does not replace Docker COPY/asset identities or actual image boot checks,
 * and does not grant a component release merely because a bundle tree-shakes. */
export async function checkRoleSourceClosure(root, outputPath) {
  const roles = {};
  for (const [role, entry] of Object.entries(entries)) {
    const result = await runtimeSourceClosure(root, entry);
    const imported = Object.keys(result.metafile.inputs).sort();
    const dockerfile =
      role === "worker"
        ? "packages/supervisor-host/Dockerfile"
        : role === "volumeGateway"
          ? "packages/sandbox-control/Dockerfile.volume-gateway"
          : undefined;
    if (dockerfile) {
      const copies = (await readFile(root + "/" + dockerfile, "utf8"))
        .replace(/\\\r?\n\s*/g, " ")
        .split("\n")
        .filter((line) => line.startsWith("COPY ") && !line.includes("--from="))
        .flatMap((line) => line.trim().split(/\s+/).slice(1, -1));
      for (const path of imported)
        assert(
          copies.some((source) => path === source || path.startsWith(source + "/")),
          `${role} runtime source missing from Docker COPY: ${path}`,
        );
    }
    const bytes = new Map();
    for (const output of Object.values(result.metafile.outputs))
      for (const [path, value] of Object.entries(output.inputs))
        if (value.bytesInOutput > 0) bytes.set(path, (bytes.get(path) ?? 0) + value.bytesInOutput);
    const externalImports = [
      ...new Set(
        Object.values(result.metafile.inputs)
          .flatMap((input) => input.imports)
          .filter((input) => input.external)
          .map((input) => input.path),
      ),
    ].sort();
    if (role === "worker")
      for (const path of imported)
        assert(
          !/^packages\/(control-plane|accounting)\//.test(path) &&
            !/^packages\/runtime-core\/src\/(?:index|session-projector|postgres-durable-commit-projector|frozen-history(?:-window)?)\.ts$/.test(
              path,
            ),
          `Worker runtime import crosses its role: ${path}`,
        );
    if (role === "volumeGateway")
      for (const path of imported)
        assert(
          !/^packages\/(database|domain|event-log|session-attachments)\//.test(path),
          `File gateway runtime imports a removed package implementation: ${path}`,
        );
    if (role === "sessionApi" || role === "toolHost")
      for (const path of imported)
        assert(
          !/^packages\/sandbox-control\/src\/(?:index|fixed-guest-sandbox-provider|cubesandbox-sandbox-provider|resource-backend-fleet)\.ts$/.test(
            path,
          ),
          `${role} imports provider assembly instead of a narrow client: ${path}`,
        );
    roles[role] = {
      entry,
      imported,
      contributing: [...bytes.keys()].sort(),
      externalImports,
    };
    console.log(
      `role_source_closure_passed role=${role} imported=${imported.length} contributing=${bytes.size} external=${externalImports.length}`,
    );
  }
  const contextRules = new Set((await readFile(root + "/.dockerignore", "utf8")).split("\n"));
  for (const [role, family, entry, assets] of independentSessionImages) {
    const dockerfile =
      "packages/" + (family === "worker" ? "supervisor-host" : "control-plane") + "/Dockerfile";
    const copies = (await readFile(root + "/" + dockerfile, "utf8"))
      .replace(/\\\r?\n\s*/g, " ")
      .split("\n")
      .filter((line) => line.startsWith("COPY ") && !line.includes("--from="))
      .flatMap((line) => line.trim().split(/\s+/).slice(1, -1));
    const closure = await runtimeSourceClosure(root, entry);
    for (const file of [...Object.keys(closure.metafile.inputs), ...assets]) {
      assert(
        copies.some((src) => src === file || file.startsWith(src + "/")),
        role + " missing from matched image: " + file,
      );
      if (file.startsWith("scripts/"))
        assert(contextRules.has("!" + file), role + " missing from Docker context: " + file);
      if (family === "worker")
        assert(
          !/^packages\/(control-plane|accounting)\//.test(file),
          "Worker imports control-side source: " + file,
        );
    }
    console.log("matched_session_entry_passed role=" + role + " entry=" + entry);
  }
  if (outputPath)
    await writeFile(
      outputPath,
      JSON.stringify(
        {
          format: 1,
          revision: execFileSync("git", ["rev-parse", "HEAD"], {
            cwd: root,
            encoding: "utf8",
          }).trim(),
          esbuildVersion,
          roles,
        },
        null,
        2,
      ) + "\n",
      { mode: 0o600 },
    );
}
