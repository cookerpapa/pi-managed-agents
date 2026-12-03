import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

const require = createRequire(new URL("../packages/event-log/package.json", import.meta.url));
const manifest = require.resolve("@confluentinc/kafka-javascript/package.json");
const version = "1.10.1";
assert.equal(require(manifest).version, version, "Review native artifacts for this Kafka version");
// SHA-256 from Confluent's release assets; the module digest identifies an
// already-prepared install and checks the exact bytes promoted from staging.
const pins = {
  127: {
    archive: "c4877f009b9e1e8dabd838d2a4869cbb5e4e217a2d85e246f56579f0e2484c50",
    module: "48e0b54bf451fa09261bdd3434d1b5e418feee2b9a9aea568053652179716ba2",
  },
  137: {
    archive: "d646432ccea8de36494078f89cbf047bbdb0d9337cb382273759c7ed24e92abd",
    module: "6523243932837575e0e068f44ff1472721df56ab21c3e8f75c6996a5a4962094",
  },
};
const abi = process.versions.modules;
const pin = pins[abi];
assert(
  process.platform === "linux" &&
    process.arch === "x64" &&
    process.report.getReport().header.glibcVersionRuntime &&
    pin,
  `No reviewed Kafka native artifact for ${process.platform}/${process.arch}, Node ABI ${abi}`,
);
const asset = `confluent-kafka-javascript-v${version}-node-v${abi}-linux-glibc-x64.tar.gz`;
const url = `https://github.com/confluentinc/confluent-kafka-javascript/releases/download/v${version}/${asset}`;
const entry = "Release/confluent-kafka-javascript.node";
const build = join(dirname(manifest), "build");
const target = join(build, entry);
const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");

async function download(dispatcher) {
  for (let attempt = 1; ; attempt++) {
    try {
      const response = await fetch(url, { dispatcher, signal: AbortSignal.timeout(60_000) });
      if (!response.ok) {
        await response.body?.cancel();
        throw Error(`HTTP ${response.status} downloading ${asset}`);
      }
      return Buffer.from(await response.arrayBuffer());
    } catch (error) {
      if (attempt === 3) throw error;
      await delay(1000 * attempt);
    }
  }
}

const existing = await readFile(target).catch((error) => {
  if (error.code !== "ENOENT") throw error;
});
if (!existing || digest(existing) !== pin.module) {
  await mkdir(dirname(target), { recursive: true });
  const { EnvHttpProxyAgent } = require("undici");
  const dispatcher = new EnvHttpProxyAgent({
    httpProxy: process.env.http_proxy ?? process.env.HTTP_PROXY ?? process.env.npm_config_proxy,
    httpsProxy:
      process.env.https_proxy ?? process.env.HTTPS_PROXY ?? process.env.npm_config_https_proxy,
    maxResponseSize: 16 * 1024 * 1024,
  });
  const staging = await mkdtemp(join(build, ".kafka-native-"));
  try {
    const bytes = await download(dispatcher);
    assert.equal(digest(bytes), pin.archive, "Kafka native archive SHA-256 mismatch");
    const file = join(staging, "archive.tgz");
    await writeFile(file, bytes);
    assert.equal(
      require("tar/package.json").version,
      "8.0.5",
      "Review the Kafka archive extractor",
    );
    const tar = require("tar");
    await tar.x({ file, cwd: staging, strict: true }, [entry]);
    const modulePath = join(staging, entry);
    assert.equal(
      digest(await readFile(modulePath)),
      pin.module,
      "Kafka native module SHA-256 mismatch",
    );
    await rename(modulePath, target);
  } finally {
    await Promise.all([dispatcher.close(), rm(staging, { recursive: true, force: true })]);
  }
}
assert.equal(require("@confluentinc/kafka-javascript").librdkafkaVersion, "2.15.1");
console.log(`Verified Kafka native module for Node ABI ${abi}, librdkafka 2.15.1`);
