# Debian device integration checks

The fixture uses the production account controls, gateway, Worker tools and Linux client from [decision 43](../../docs/adr/0043-personal-devices.md). It creates a temporary account, enrolls a real client process with a one-use ticket, waits for the outbound socket and explicitly grants access to the test family. The device runs the Rust Guest under Bubblewrap. Its only shared directory is disposable and initially contains a generated report. The default Agent workspace stays separate.

## Reproduce

Use Node.js 24 on Debian 13 amd64 with unprivileged user namespaces, Bubblewrap 0.12.0, Rust 1.85 or newer and a disposable PostgreSQL instance. The PostgreSQL role needs CREATEDB. Run from the repository root as a non-root user.

```sh
npm ci
cargo build --locked --release --manifest-path guest/Cargo.toml
export PMA_TEST_DEVICE_GUEST="$PWD/guest/target/release/pma-guest"
export PMA_TEST_DATABASE_URL=postgresql://localhost/pma_test
npx vitest run test/device-link test/device-mcp.test.ts test/device-client.test.ts test/device-grants.test.ts test/personal-device.test.ts test/device-actions.test.ts test/device-relay.test.ts test/environment-routing.test.ts
```

To include the optional [reference filesystem server](https://github.com/modelcontextprotocol/servers/tree/main/src/filesystem), install it in an empty test directory before running the suite. The fixture checks the version and copies its dependencies into a temporary read-only mount. The isolated server writes to private scratch. A second test pairs and reconnects the same reference program in host mode with only a disposable directory configured. The reference package is excluded from the release archive.

```sh
export PMA_TEST_MCP_ROOT="$(mktemp -d)"
npm install --prefix "$PMA_TEST_MCP_ROOT" --ignore-scripts --no-audit --no-fund --save-exact @modelcontextprotocol/server-filesystem@3.0.0
npx vitest run test/device-link/local-mcp.test.ts test/device-mcp.test.ts test/device-actions.test.ts
```

The live model check below uses a second, independent Session when this variable is set. It selects the local service and reads a fresh random marker through its only authorized tool. It sends only synthetic test data to the configured model.

To exercise an unpacked release instead of the source companion, point `PMA_TEST_DEVICE_CLIENT` at its client.mjs and `PMA_TEST_DEVICE_GUEST` at its pma-guest. Keep the packaged device-files.py beside client.mjs.

To include the default cloud workspace in the same tool batch, install the BoxLite adapter with `npm ci --prefix runtimes` and point `PMA_TEST_BOXLITE_IMAGE` at a local [Guest image](../../docs/sandboxes.md). For projected writes, set `PMA_TEST_KAFKA_BROKERS` to three dedicated brokers. Use an isolated test network. Each lab uses its own database, unique three-replica topic when Kafka is enabled, and disposable workspace when BoxLite is enabled.

| Check | What it verifies |
|---|---|
| [Device delivery](fast-delivery.test.ts) | Read-only admission under a Session lock, late and duplicate copies, inline results, delayed delivery over reconnect, Stop and stale permissions |
| [Environment selection](environments.test.ts) | Two clients, ambiguous calls and mixed rounds, device and cloud copies, cross-gateway approvals and replacement |
| [Local MCP](local-mcp.test.ts) | Real companion, approval across Worker handoff, revocation, loss before reply, optional reference file operations |
| [MCP transport](../device-mcp.test.ts) | Concurrent calls, private scratch, malformed replies, timeout, catalog changes and single delivery under SDK retry |
| [Tool-only device](instrument.test.ts) | Named actions, fixed manifest, deferred discovery, long names, grant changes, handoff and an implicit cloud computer alongside an instrument |
| [Development](development.test.ts) | Scoped discovery, explicit Skill reads, binary round trip, no overwrite, same-client reply recovery and revocation. Set `PMA_TEST_DEVICE_LARGE=1` to exercise the full 256 MiB transfer boundary |
| [Worker handoff](trial.test.ts) | Hold a real read in flight during normal drain or forced lease expiry. Count command frames, recover the original report, check that another family in the same workspace cannot discover or use the device. With BoxLite, compare the cloud and device paths before and after handoff. |
| [Lost reply](trial.test.ts) | Stop the client during a read. A new client uses its saved enrollment and gets a new connection. Only the next independent request reaches it. Revocation blocks the next read. |
| [Device policy](../device-client.test.ts) | Check file and command boundaries, writable vs read-only exports, directory replacement, enrollment and duplicate operations. |
| [Authorization](../device-grants.test.ts) | Resolve real agent families, workspaces and membership in PostgreSQL. |
| [Approval and reconnect](../personal-device.test.ts) | Exercise gateway restart, a reviewed write across handoff, policy changes and stale decisions when a socket moves between gateways. |

## Optional model test

Set `PMA_TEST_DEVICE_MODEL` to a model in the pinned OpenAI Responses catalog, `PMA_PROXY_BASE_URL` to `http://127.0.0.1:PORT/v1` and `PMA_PROXY_API_KEY_FILE` to a local proxy key file. Run `npx vitest run test/device-link/trial.test.ts -t natural-language`. This sends synthetic test data to the configured model and can use paid quota.

The model must discover an online Debian device, request `pwd` and read `report.txt` in its read-only share, then report both the directory and the random marker. The prompt includes neither the device ID nor that value. No general sandbox tools are registered in the model test.

These checks use separate processes on one loopback host. They do not certify Internet exposure, TLS termination or multi-host capacity. The expiry test advances a test lease deadline, and the disconnect test terminates only the fixture's own client.

## Native providers

The [Node provider](sdk.test.ts) test pairs the simulated instrument, checks exact approval, interrupts the connection and recovers the result without repeating the measurement. The [Kotlin test](kotlin.test.ts) launches the actual JVM link on a private loopback socket and verifies a tool invocation through the same gateway and Worker. The JVM classpath is optional. Build the SDK using the [Android build prerequisites](../../android/README.md#build), then run these commands from the repository root with a disposable PMA_TEST_DATABASE_URL.

~~~sh
export PMA_TEST_KOTLIN_CLASSPATH="$(cd android && ./gradlew -q :device-link:probeClasspath)"
npx vitest run test/device-sdk.test.ts test/device-link/sdk.test.ts test/device-link/kotlin.test.ts
~~~

Android acceptance on 2027-01-02 used a fresh Android 15 x86_64 emulator and a separate test build trusting a temporary local TLS certificate. The app connected to a TLS ingress at the emulator host alias, with no ADB port forwarding. A disposable PG instance, the normal scheduler, Worker and Gateway, and a deterministic model drove the app's calculator, read back 42, then checked background disconnect, explicit reconnect and local stop. ADB only installed and inspected the test app and interacted with its onboarding and lifecycle controls. The signed release rejected the untrusted test certificate and no enrollment was admitted. No physical device, public cellular connection or unrelated app was used.
