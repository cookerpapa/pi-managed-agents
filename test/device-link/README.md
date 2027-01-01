# Debian companion trial

Can a coding agent read a report on a second computer without moving its project? This opt-in fixture runs both ends on one Debian host. It does not add a device to an account or enable a remote login. See [decision 42](../../docs/adr/0042-device-trial.md).

The fixture grants one managed Session in a disposable account access to a separate client process. The client opens an outbound WebSocket on loopback with a single-use ticket. Its Bubblewrap namespace runs the existing Rust Guest. Only a copy of a generated text report and a minimal runtime are present. The device supports two fixed actions. The server cannot supply a shell command or a path. The client exits with the trial.

- `list_environments()` returns the current workspace and the permitted device ID and availability.
- `device_inspect({deviceId, action: "pwd"})` returns the isolated directory `/device`.
- `device_inspect({deviceId, action: "read"})` returns the read-only report snapshot. The limit is 16 KiB of UTF-8 text.

The Worker uses the existing remote command path. A tool memo covers the device, connection and operation. PostgreSQL admits at most one dispatch and stores the reply until the native Task settles. If the link breaks after send, the result is unknown. Neither a new connection nor a replacement Worker reissues that read. The device service remains alive during Worker handoff. The fixture keeps pairing and authorization in memory.

## Reproduce

Run on Debian 13 amd64 as an unprivileged account with user namespaces enabled, Bubblewrap 0.12.0, Node 24, Rust 1.85 or newer, and a disposable PostgreSQL 17 instance. Use a test role with CREATEDB. The suite creates and removes its own databases.

```sh
npm ci
cargo build --locked --release --manifest-path guest/Cargo.toml
export PMA_TEST_DEVICE_GUEST="$PWD/guest/target/release/pma-guest"
export PMA_TEST_DATABASE_URL=postgresql://localhost/pma_test
npx vitest run test/device-link
```

For the full combined trial, also install the pinned BoxLite adapter with `npm ci --prefix runtimes`, set `PMA_TEST_BOXLITE_IMAGE` to a local [Guest image](../../docs/sandboxes.md) and set `PMA_TEST_KAFKA_BROKERS` to three dedicated test brokers. Use an isolated test network. The test provisions a unique three-replica topic and waits for deletion of its disposable VM before dropping the database. The ordinary Bash tool is exercised only with BoxLite enabled.

To try a real model, set `PMA_TEST_DEVICE_MODEL` to a model from the pinned OpenAI Responses catalog, `PMA_PROXY_BASE_URL` to the local proxy at `http://127.0.0.1:PORT/v1`, and `PMA_PROXY_API_KEY_FILE` to its key file. Then run `npx vitest run test/device-link/trial.test.ts -t natural-language`. This contacts the configured model with synthetic data and can use paid quota. It omits the general sandbox tools. The prompt supplies neither the device ID nor the expected random value.

## Observations on 2027-01-01

| Trial | Observed outcome |
|---|---|
| Live model, direct PostgreSQL | The model discovered the device, requested each action once and reported both the path and the random value. |
| Deterministic model, three Kafka replicas, Projector, PostgreSQL and BoxLite KVM | Concurrent commands returned `/workspace` in the managed VM and `/device` on the companion. The managed path stayed the same after handoff. |
| Drain and forced lease expiry | A delayed read returned once after a normal park and once in a separate trial with epoch 2 taking over. Each trial sent one read. |
| Disconnected client | An in-flight read became unknown. Only a fresh operation reached a re-paired client. Revocation blocked a subsequent read. |
| Unassigned Session in the same workspace | Both calls were denied. The test report remained private. |

This tests process boundaries, not Internet reachability, sustained load or permanent enrollment. The expiry test advances the lease deadline in the disposable database. It does not kill a production Worker. The device extension uses synchronous admission for its own requests. Ordinary sandbox calls and projection retain their existing paths.
