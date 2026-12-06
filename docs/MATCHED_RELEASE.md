# Matched and planned release

Use the maintained operator from a clean, committed checkout. It plans artifacts,
serving roles and physical maintenance separately under
[ADR-0320](adr/0320-release-plans-and-artifact-reuse.md). Preparation does not change
the serving catalog. All builds and native/live checks on the WSL host run serially.

The ADR-0337 candidate changes the projection format under migration `228_native_usage_and_chat_history`. Before a permanent matched upgrade, retire development conversations using the obsolete usage journal or frozen system frames via normal Session deletion, including dependent families that retain those frames, and allow shared history collection to complete. The release preflight checks for those data while the existing API is still available. The migration checks again after draining writers. Native commit fingerprints and immutable Fork directory ranges make deleting individual live usage writes or frames from an old retained history invalid. Accounts, model/provider configuration, credentials and resource ownership have separate lifetimes.

The current verified record is `projector-idle-eof-20261118-r1`, schema 226, catalog v2, Session
topic v22, reply topic v4, resource capsule 4, provider contract 1, Guest executor
1, fixed Tool payload 7, and public terminal 2. Core, Tool-host
and Web artifacts retain their own source revisions. The
[latest investigation and delivery](reports/projector-sql-diagnosis-20261118.md)
records the idle-EOF correction, all-partition snapshot/recovery acceptance and
SQL/client cost measurements. Two images were built and twelve reused; production
pool settings and native compute/storage were preserved. SQL restructuring remains
a proposed next slice. The
[preceding delivery](reports/projector-prefetch-memory-delivery-20261118.md) records
bounded Projector prefetch, coalesced progress confirmation, coherent identity
caches and safe live-state cleanup. Three artifacts were built and eleven reused;
native compute/storage were preserved. Serial live recovery and load checks retain
the remaining sustained-throughput limit and the first live admission anomaly.
The [preceding delivery](reports/projector-admission-delivery-20261117.md) records shared
Worker producers, Projector admission, exact input confirmation and model charge
eligibility. Six artifacts were built and eight reused; native compute and storage
were preserved. Serial live recovery and load tests retain the unresolved
high-concurrency settlement limit. The
[preceding query delivery](reports/terminal-history-query-repair-20261117.md) records direct
terminal metadata and bounded family selection, one built/thirteen reused
artifacts, preserved original assets and serial load/recovery acceptance. The
[claim-query delivery](reports/run-claim-query-repair-20261116.md) records bounded Run
claim lookups, two built/twelve reused artifacts, loaded plans, recovery and
remaining throughput variability. The
[preceding throughput delivery](reports/workload-release-throughput-20261116.md)
records workload build isolation, history-query repairs and cached scans.
The [HTTP MCP delivery](reports/http-mcp-delivery-20261115.md) records HTTP MCP catalogs,
native original-reply recovery and serial live acceptance. The
[client/service delivery](reports/client-service-delivery-20261114.md) records
shared clients, local execution, service minutes and registered-template repair.
The [preceding delivery](reports/decoupling-delivery-20261113.md) records independent
storage, component-only rollouts and zero-restart metadata publication.

## Prepare and inspect

```sh
node --import tsx scripts/run-matched-release.mjs prepare /private/releases/candidate-1 candidate-1
node --import tsx scripts/run-matched-release.mjs preflight /private/releases/candidate-1
```

Build downloads normally use the configured upstream proxy. For a verified
direct route, prefix `prepare` with `PI_CLOUD_BUILD_PROXY_MODE=direct`; this clears
proxy aliases only in that operator's subprocesses, including native installers
that ignore `NO_PROXY`. It does not rewrite the persisted proxy, serving application
settings or Docker daemon image-pull policy. Default mode remains `configured`.

The private `release-plan.json` records the baseline, changed source, actual Docker
COPY inputs, artifact identities, original provenance, serving role catalog,
contract/maintenance reasons and required gates. Read the printed build/reuse and
role plan before applying. Do not rebuild a serving tag in place.

Under [ADR-0327](adr/0327-workload-build-inputs.md), Node workload Dockerfiles use
the generated `pma-dependencies` named context. The maintained operators and CI
invoke `scripts/build-workload-image.mjs`; direct `docker build` without that
context is not the supported path. Run `npm ci --ignore-scripts` first to install
the source-pinned pruning tool. It derives manifests and lockfiles from the one
root lockfile, preserves registry pins/integrity and excludes unrelated test
dependencies. The generated bytes and recipe participate in image/Guest identity.
The initial packaging cutover remains a matched release; future unrelated root
lockfile edits do not require rebuilding those images or replacing Guest VMs.

An isolated supported Web, Session API, ordinary Tool-host, Session decoder or
retention, Worker bootstrap or provider change delegates to the existing
[component operator](COMPONENT_RELEASE.md). CI uses the same reviewed source
allowlist. Unclassified or shared changes remain on matched verification.
Explicit model catalog publication still uses its supplied catalog file; a release
must not replace the user's model configuration with a repository seed.

Unchanged artifacts retain their exact reference, image ID and original source
revision. A shared host image does not erase independently published role versions.
Only changed or missing node-cache images are imported. Stock Cube images can keep
their prior version tags; no metadata-only rebuild is needed to make them look new.

Evidence records scanner/policy and vulnerability-database identities. A scan can
be reused only when all of those and the immutable image match. Its original scan
time and checksum-covered reports remain visible. Otherwise scan the retained
image again. Old evidence without database identity requires a fresh scan once.
The four exact official Cube images retain the owner's
[fixed exception](adr/0310-stock-cube-release-exception.md); no general scan bypass
or hidden source/dependency patch is allowed.

For this private deployment, the owner explicitly chose cached vulnerability
databases on 2026-11-16. Publication now reuses an existing local vulnerability
and Java database even after its advertised `NextUpdate`, preserving the original
dates and recording `reuse-local-cache` in the evidence. Only an absent cache
bootstraps a download. Set `PI_CLOUD_REFRESH_VULNERABILITY_DATABASES=1` for a
deliberate refresh, or pass `--refresh-databases` to the evidence command.
This changes download freshness policy, not scan findings or artifact provenance.

A pure root Chart version change is validated against the complete installed
manifest. Only the top-level informational chart label may differ. It uses
`--no-hooks`, builds no image and verifies unchanged Pod UIDs. Documentation-only
changes with unchanged artifact inputs produce a no-op candidate.

## Apply and recover

If preparation finished building images but the evidence step was interrupted,
resume that step without rebuilding or replacing the serving baseline:

```sh
node --import tsx scripts/run-matched-release.mjs resume-prepare /private/releases/candidate-1
```

The frozen plan retains its original artifact revision. A newer operator revision
may contain only reviewed operator/docs/test changes; evidence records that
revision separately. Missing images, changed labels/reused digests, Guest inputs
or serving/native plans fail the resume. It completes evidence and preflight only;
the same `apply` command below still owns writer draining and resource maintenance.

```sh
node --import tsx scripts/run-matched-release.mjs apply /private/releases/candidate-1
```

The matched path still settles Runs, pending seals/replay suffixes, uploads and
terminal holders before stopping writers. Known component scopes avoid this
whole-application drain through their verified replacement contract. An unknown
combined application change remains conservative; it is not automatically a
zero-interruption release.

Native compute/storage retirement is conditional on the recorded Guest, native,
storage or ownership contract change. A compatible application cutover preserves
native compute and Workspace files. Physical maintenance keeps stable machine
intent, original cleanup targets, exact attachment holds and quota reservations
until positive absence is confirmed. Missing heartbeat, route or inventory rows
are not that proof. Never retry an uncertain native create or arbitrary shell.

Under [ADR-0324](adr/0324-registered-templates-and-matched-publication.md), publish
the deployment-owned primary backend's registered template IDs/revision after
native template registration and before resource controllers restart. Updating
only `cubesandbox/template.json` is insufficient. Preserve registry metadata and
credentials; foreign endpoints and custom template sets require explicit coordination.
An early Cube creation receipt is usable for cold cleanup only after creation
completion or positive deletion is confirmed. Unknown creation stays pending.

`apply-started.json` binds an interrupted publication to the exact baseline and
plan. Forward repair accepts only that candidate's baseline/planned image
references. It must still satisfy the drain and physical guards. An unrelated
image or another publication is refused. After schema/physical cutover, a failed
application start remains offline for repair; there is no blind old/new rollback.
The final deployment manifest is recorded only after the maintained final steps.
Reapplying a completed candidate verifies it without repeating resource retirement.

Preserve accounts, model/provider configuration, credentials, conversation
attachments and Workspace bytes. The matched workflow refuses physical maintenance
when it would retire an existing dedicated development machine. A dedicated
machine keeps its original instance across supported upgrades. Compute retirement
continues to cover eligible elastic instances.

## Workspace persistence handoff

[ADR-0318](adr/0318-workspace-persistence-and-native-mounts.md) required one cold
adoption, completed in this deployment. A deployment that still needs that
ownership handoff must stop API/Workers/management, uploads, file gateways and actual native
storage consumers using the existing recorded guard. Verify the owned XFS mount,
its identity and original generations; do not format or create an empty substitute
for known missing data. The existing root storage helper adopts metadata without
copying user files. PG stores pool/generation/initialization state.

An old cleared quota-pending flag does not prove that storage was initialized:
unused Workspaces can have deferred quota reconciliation. Adoption distinguishes
those using the helper's durable knowledge and indexed prior resource/file use.
Missing known or previously used bytes stay unresolved.

After the new supported mount hook is actually installed and hash-checked,
retire old Cube volume registrations through ordinary APIs and confirm metadata
absence. The new Destroy hook does not delete Workspace bytes. Exact holds and
physical quiescence remain mandatory. Completed private extension-table removal
and legacy holder initialization are no longer part of ordinary publication.

The pool's private journal and `native-storage-maintenance.json` retain interrupted
cold-operation state. Only the existing bound proof can resume an unfinished
filesystem handoff after reboot. Do not discard ownership records to make a retry
appear empty.

## Acceptance

Run the appropriate source, real PG, RF3 transport, native Guest, mount/storage,
image closure and scan gates in [EVALUATION](EVALUATION.md). Then exercise the
actual affected flows, including cancellation, original-reply Worker recovery,
management outage, images/attachments, Skill lifecycle, backend registration and
physical cleanup. Test resources use disposable owned tenants; original user
conversations are not fault fixtures.

```sh
PI_CLOUD_LIVE_CUBESANDBOX_CHECK=1 npm run production:check
PI_CLOUD_LIVE_NATIVE_INPUT_CHECK=1 node --import tsx scripts/run-live-native-input-check.mjs
PI_CLOUD_LIVE_RELEASE_CHECK=1 node --import tsx scripts/run-live-release-acceptance.mjs
```

Use the existing handoff driver with `PI_CLOUD_LIVE_HANDOFF_ROLE=session-api` or
`pi-worker`; require the same logical Run and one original Tool effect. Diagnostic
probes never enter model history or authorize deletion. The 30-minute retention
fixture and management-outage variant remain required when expiry behavior changes;
advancing an owned deadline is not an elapsed-time test. No 131 MiB cold-provider
request is required by this release.

Publish the optional [BoxLite node](BOXLITE_EXECUTION.md) separately from matching
host/Guest artifacts, then register it through the PG directory. Keep device tests
serial. Confirm owned resource/Workspace purge before deleting fixture ownership.
Keep private reports private; publish source/artifact identities, outcomes and
material limits in the release report. Historical cutovers remain in the indexed
ADRs and delivery reports, not as competing instructions in this procedure.
