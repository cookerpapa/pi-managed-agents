# ADR-0381. Bind the execution target to the Turn and retain elastic compute on tool admission

The integrated #52 receipt, idle-window and chat reporting decisions are maintained in [ADR-0382](0382-source-model-receipts-and-elastic-idle-window.md).

Accepted for the integrated #52 candidate. The current deployment still follows ADR-0314 and ADR-0307. The resource manager remains the sole owner of physical lifecycle and PG expiry. The following changes the source of elastic activity for the independent Session path.

## Binding and expiry

### #52 decision after the v40 schema review

The Projector decides whether a Session writer may dispatch a particular operation at its position in the Session log. Once granted, that operation remains eligible through Worker lease expiry and takeover, subject to its original deadline, explicit cancellation and current resource authorization. The executor uses the work's frozen logical target and verifies tenant, permitted capabilities and physical resource state. Reading frozen configuration by reference is permissible. Testing the original Worker's current lease, fencing token or Turn state as a condition of executing an already granted operation would contradict this decision.

For a registered device, binding preparation must consume the authenticated dispatch from the Projector through the execution path. The direct Worker binding endpoint currently receives an execution reference alone. Retire that route on the matched path when moving binding preparation; relaxing its authorization in isolation would allow a stale Worker to bypass admission. Device revocation and closing an old physical route remain enforceable. Exact cancellation still targets the original operation and executor boot.

Acceptance covers a call granted at offset 100, writer fault at 101, and first binding preparation after takeover. With an authorized destination and an unexpired deadline, that call can execute once in the test; later obsolete output is rejected at the Projector. Repeat with explicit resource revocation, a lost physical acknowledgement, and a direct Worker request lacking the grant. Check the cloud Guest and registered device separately. These are pending implementation gates.

### Logical workspace and physical allocation

Freeze the Session's logical workspace, cwd, compute selection and device grants at Turn opening. A managed Turn starts without a physical allocation. On confirmed workspace binding registration record the actual allocation identity on that Turn in the same PG transaction. Keep it after the VM is reclaimed. Repeated registration for the same physical allocation is idempotent. Changing the Session default after terminal settlement applies to later Turns. Recovery takes over the same Turn. A different physical generation must not silently replace the target of an already admitted operation. Registered device grants use their target and boot identities. Installation must preserve the distinction between Cube/BoxLite workspace compute, managed Android and BYO devices.

The Projector admits the ordered intent, projects it and grants dispatch. The sandbox tool executor prepares/obtains the granted environment asynchronously and handles cancellation by original operation identity. A worker fault seals that writer's history and rejects later obsolete output. The seal is not a broadcast command to cancel all previously granted tools across ordinary, Session command, Skill and MCP executors. Explicit Stop and resource revocation still protect the actual execution boundary. Never start or redirect an uncertain old shell operation on a replacement allocation.

For an admitted call that actually needs managed elastic compute, the executor checks the confirmed coverage for the tenant and physical allocation. A miss or insufficient coverage asks the resource manager for a conditional renewal. The database clock and the allocation's recorded window determine the deadline. With the standard 30-minute window and one-minute buckets, a call at 10:01:15 can extend the deadline to 10:32:00. Maintain the later of existing and requested deadlines and return positive coverage for each still-open allocation. An elapsed deadline makes the VM eligible for reclamation. Whichever operation first obtains the resource lock decides the renewal/closure race. A closed allocation stays closed, even if its process is still visible.

Keep the confirmed coverage in bounded execution memory. Merge simultaneous requests for the same allocation and batch different allocations. Expired operations and replay-only projection cannot renew a VM. Eviction, lost acknowledgement and executor replacement require renewed proof from the resource owner. A cache hit grants no permission to use a revoked resource. Human terminal/preview interactions keep their own explicit holds. Ordinary model thinking generates no keepalive; a new human Turn can retain an already allocated environment once under ADR-0346. Pure chat never creates compute. Supersede the periodic Worker resource declaration on the matched path. A recovery deadline or diagnostic probe is not an activity source.

The first Worker claim freezes the project environment version ID in the existing
Turn workspace grant. An elastic allocation uses that exact version after a
project image change. A dedicated machine supplies its own pinned version.
A replacement Worker retains the original grant and the next Turn selects anew.

On the independent Session path a physical route is never required to project
a workspace tool intent. The granted operation carries its logical Session,
Turn, writer, original operation and source position across the execution
boundary. Resource reservation authorizes the frozen compute identity of that
Turn. An executor may only submit to the allocation confirmed by management.
A result with uncertain physical effects cannot select another machine. Retain
the original reply deadline, admission ordering and explicit cancellation.

## Accounting and integration

Resource management owns available service intervals in compute_service_periods. An idle deadline reserves future availability; recording a reservation produces no usage receipt or advance charge. Use confirmed elapsed service, the frozen capacity contract and the actual lifecycle cutoff, as in ADR-0323. Count a shared physical allocation once, waive unconfirmed gaps and final fractional minutes, and exclude post-cutoff physical cleanup. BYO compute stays exempt. Show physical reclamation timing separately. Distinguish the optional minute of reserved availability from cleanup lag when checking price policy.

For model usage apply ADR-0355 and the source-delivery goal of issue #49 together. CLIProxyAPI is the source of provider usage and supplies idempotent PG receipts. Keep attribution to the invocation, upstream attempt, writer identity and fencing token. A delayed receipt from a superseded writer still measures actual provider consumption. Determining customer eligibility (if offered) belongs to downstream reconciliation using stable request identities and accepted execution evidence. A content hash, the writer current at read time, and a missing provider receipt cannot establish a charge. The Projector performs no financial writes. Session /usage reads provider totals on demand through the accounting reader; /status reads the current model context. Metering can periodically settle immutable minute receipts and valuations. It is outside model execution, tool handoff and allocation lifecycle.

#52 must verify source PG ingestion with Metering offline, replay/idempotency, late A after B takeover, minute rounding, idle expiry, shared compute and BYO on the actual candidate. Do not treat an HTTP-injected fixture or the existence of the #49 draft as verified direct PG integration.
