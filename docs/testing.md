# Testing Pi Managed Agents

Use `node src/main.ts migrate` before starting CLI roles and `node src/main.ts migrate-metering` before the optional usage consumer. The disposable tests install their own schemas. The [installer checks](../test/storage-command.test.ts) exercise a fresh database and an already-locked business table. The [Turn progress suite](../test/turn-progress.test.ts) covers Stop races, out-of-order expiry and the empty mailbox boundary.

The [Debian device tests](../test/device-link/README.md) cover outbound pairing, family grants, approval, gateway replacement, lease expiry and optional live model discovery.

The [history search comparison](performance/history-search.md) covers frequent hits, misses and matches confined to native metadata.

Type checking includes unused locals and parameters in the runtime, client and tests. The [mixed load driver](../test/mixed-load/README.md) runs real Pi loops against local model and Guest simulators. The [slot and admission study](performance/mixed-load.md) compares steady continuations with independently scheduled new sessions and reports queue age, Worker resources, tool start and projection latency. The [30-minute stability and scaling study](performance/sustained-mixed-load.md) includes a recovered projection stall, Stop races and separate write-path replays. The [notification lock experiment](performance/notification-locks.md) measures the effect of moving wakeups and narrowing rollback recovery. See the [tool identity checks and sustained retest](performance/tool-trace-and-soak.md) for the Stop boundaries, 30-minute retest and a 15-minute write-path replay.

The [continuous loop benchmark](performance/loop-capacity.md) compares direct PG and Kafka with independent tool admission, durable replies and active projection. The [remote admission experiment](performance/tool-admission.md) measures Kafka ACK through dispatch with projection stopped. The [tool reply experiment](performance/tool-reply-recovery.md) exercises delayed delivery, Kafka fencing and PostgreSQL rollback in an isolated database.

```sh
npm ci
npm run typecheck
cargo test --locked --manifest-path guest/Cargo.toml
PMA_TEST_DATABASE_URL=postgresql://user:password@localhost:5432/test_db npm test
```

Run `npm run test:web` with `PMA_TEST_DATABASE_URL` and Chromium (`PMA_CHROMIUM` defaults to `/usr/bin/chromium`). This builds the client and exercises a real browser with a disposable database, the scheduler, a Worker and a deterministic model. Set `PMA_TEST_KAFKA_BROKERS` for the three-replica projection path and `PMA_TEST_BOXLITE_IMAGE` for the optional [Guest](sandboxes.md) round trip. Use a matching Guest image built with `scripts/build-guest.py`. Use a newly built image with both Rust Guest features (`pma.tool.v1`, `pma.mount.v1`) and the pinned Pi image modules. The resident Guest test uses disposable mounts and pauses and terminates only its own VM’s Guest.

Use a disposable database for testing. The suite creates the `pi_durable`, `pma_platform` and `pma_auth` schemas and leaves randomly named test Sessions in it. The scheduler tests also create and remove temporary databases so their Workers claim only that test's mail. The PostgreSQL test role needs permission to create those databases. With no `PMA_TEST_DATABASE_URL`, the suite runs the SQLite reference checks. The PostgreSQL suite covers the SDK contract, directed wakes, mailbox admission, per-run agent settings, shared Turn workspaces, lease races and takeover with separate Worker processes.

For the optional CLIProxyAPI integration test, build the native plugin with `make -C gateway` first. Install the [gateway dependencies](model-gateway.md#installation-on-linux-amd64) and set `PMA_TEST_CPA_BINARY` to the official binary. The test supplies its own synthetic credentials and requires the three Kafka brokers.

The live subagent smoke test uses an OpenAI Responses-compatible proxy and a real model. It sends a synthetic marker and verifies that a branch can read it, a fresh child cannot, and the parent sees the creation confirmation and no private child answer. Supply a loopback proxy base URL ending in `/v1`, a file containing the proxy's client key, a model ID from the pinned Pi catalog, and a test PG connection.

```sh
PMA_PROXY_BASE_URL=http://127.0.0.1:8317/v1 \
PMA_PROXY_API_KEY_FILE=/path/to/local-proxy-key \
PMA_MODEL_ID=gpt-6-luna \
PMA_TEST_DATABASE_URL=postgresql://user:password@localhost:5432/test_db \
npm run test:subagent:live
```

The storage implementation is adapted from [Pi Durable 1.0.0's SQLite backend](https://github.com/earendil-works/pi/blob/a13d35a742c6ef8462812a28fbe1d8c8b7431c32/packages/durable/src/storage/sqlite/storage.ts). The upstream MIT notice is in [licenses/pi-durable.txt](../licenses/pi-durable.txt).

## Workspace coordination

In the disposable PostgreSQL suite, `test/sandbox-budget.test.ts` covers lock pressure, shutdown and cancellation of one caller during shared preparation. `test/resource-manager.test.ts` exercises late volume creation, interrupted publication, deletion evidence and service-period deadlines. The Cube tests simulate the control API. A plain 204 must leave the allocation retiring, even after restart.

Use only a dedicated empty CephFS test pool for live volume tests. Supply `PMA_TEST_CEPH_ROOT`, `PMA_TEST_CEPH_POOL`, `PMA_TEST_CEPH_FS`, `PMA_TEST_CEPH_GROUP` and a second independent mount at `PMA_TEST_CEPH_SECOND` with the BoxLite integration settings. Run `test/sandbox.test.ts`. Verify the second client cannot acquire the same workspace lock while the first holds it. Do not enable shared management if the filesystem or mount options fail that check.
