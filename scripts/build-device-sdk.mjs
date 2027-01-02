import { execFileSync } from "node:child_process";
import { copyFileSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const destination = resolve(process.argv[2] ?? ".");
const pkg = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
const name = "pma-device-sdk";
if (existsSync(join(destination, name + "-" + pkg.version + ".tgz")))
    throw Error("Choose a destination without an existing archive");
const dir = mkdtempSync(join(tmpdir(), "pma-sdk-"));
try {
    execFileSync(process.execPath, [
        "node_modules/typescript/bin/tsc", "--strict", "--skipLibCheck", "--target", "ES2023", "--module", "NodeNext",
        "--rewriteRelativeImportExtensions", "--declaration", "--stripInternal", "--outDir", dir, "src/device-sdk.ts",
    ], { cwd: root, stdio: "inherit" });
    writeFileSync(join(dir, "package.json"), JSON.stringify({
        name, version: pkg.version, private: true, license: "MIT", type: "module", engines: pkg.engines,
        exports: { types: "./device-sdk.d.ts", import: "./device-sdk.js" },
        dependencies: { ws: pkg.dependencies.ws, typebox: pkg.dependencies.typebox },
    }, null, 2));
    copyFileSync(join(root, "LICENSE"), join(dir, "LICENSE"));
    copyFileSync(join(root, "docs/device-sdk.md"), join(dir, "README.md"));
    execFileSync("npm", ["pack", "--ignore-scripts", "--pack-destination", destination], { cwd: dir, stdio: "inherit" });
} finally {
    rmSync(dir, { recursive: true, force: true });
}
