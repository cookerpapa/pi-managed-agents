# ADR-0395. Development-machine system disk and elastic Workspace

Accepted for the #52 target on 2026-12-06. A dedicated machine keeps its original provider instance. This supersedes the automatic replacement policy in ADR-0273 for dedicated machines.

## Workspace and working directory

A dedicated development machine owns one persistent system disk and serves as one Workspace. Its machine and Workspace identities refer to the same provider instance through pause and resume. A Session choosing that machine selects its initial working directory. Other directories remain accessible through the Guest under the same execution identity and Linux permissions.

An elastic Workspace owns its volume at `/workspace`. It can be mounted into replacement elastic compute. The rest of the Guest system disk belongs to that physical allocation. A process starts in the selected working directory and can use other paths within its existing Guest permissions. Only files on the Workspace volume carry forward across replacement.

The control side freezes the logical workspace and directory in the Turn. The trusted Worker renders the working directory and storage scope in the existing Pi system section. A change in the logical target warns the model to verify old paths. A directory change on the same target describes the old and new directories. Resource management and the existing Tool Result communicate a physical replacement after dispatch. The Projector, Session history, and model request path gain no physical disk lookup.

## Storage ownership and release

Resource management reattaches to an existing instance after its own restart. Confirmed absence, stopped or failed execution, or an unsafe instance marks the dedicated machine failed and revokes its tool routes. The resource manager preserves the original allocation and its evidence for explicit release. An unavailable observation leaves the machine temporarily unavailable. The user's pause and resume intents apply to the original instance. Explicit release closes admission and retires that instance with verified deletion. Automatic allocation replacement belongs to elastic compute.

Reuse the existing Workspace identity, resource lifecycle, allocation evidence and file-browsing entry points. Migrate any existing dedicated home volume into the retained disk under drained writers and verify the migrated bytes before removing the old mount and dedicated home capacity option. Elastic volumes and their existing capacity and deletion paths continue to own the corresponding files. The flow of conversation history remains independent.

## Allocation identity after automatic replacement

The dedicated allocation ID is immutable. The retained provider request and receipt describe the same instance through release. The machine intent revision still orders user pause, resume and deletion. Remove the obsolete machine generation from its database row and provisioning and product contracts. New dedicated allocation references use the existing initial fencing value for the life of the allocation. A matched migration preserves all allocation IDs and creation evidence. An older live instance that already used a different generation must retain its original runtime until explicit release.

## Build-versus-adopt and acceptance

The pinned Cube source `4411c96ba8658a959de34693f54f4918db2a432f` exposes snapshots as point-in-time objects. Its create-snapshot endpoint delegates to the snapshot service with a name and backend. [Cube snapshot contract](https://docs.cubesandbox.com/guide/snapshot-rollback-clone). BoxLite 0.12.0 retains a local writable disk over stop/start, and documents archive export/import. The maintained adapter removes the disk when deleting the box. [BoxLite 0.12.0 contract](https://docs.rs/crate/boxlite/0.12.0).

For each backend, acceptance preserves files in the home directory and `/etc` across the supported pause/resume operation on the same instance. BoxLite pause/resume stops and starts its VM. Cube pause/resume preserves its memory snapshot. A dedicated instance that has permanently failed stays failed with its allocation identity. Explicit deletion verifies provider cleanup. Test controller restart, temporarily unavailable observation, confirmation of closed routes, and an elastic replacement that still retains its Workspace. Matched maintenance must preserve dedicated instances or refuse the cutover before retiring compute.

The existing `/home/user` data mount continues to hold pre-existing user files until a separate, verified migration into the original writable disk. The fixed providers currently qualify this home mount independently of the system disk. The model context describes the actual retained directories and same-instance lifecycle.

## Session recovery after a confirmed machine fault

For #52, the execution side reads confirmed failure evidence for the Turn's dedicated machine when a tool handoff fails. Its reply carries `development_machine_faulted` and the existing effect classification. A tool with unconfirmed effects stays unknown. Temporary observation or transport outages retain their ordinary error semantics. The Worker commits the structured Tool Result, then ends the Turn before further sampling. A replacement can end the same Turn from that committed result.

Control admission derives the rebind requirement from the existing machine row. The Session keeps its chosen machine and directory for display. The Worker skips unstarted Turns bound to a confirmed failed machine. Explicit rebind may retire such a Turn under the Session lock, retaining its pending mail for the new binding. A started Turn retains its frozen configuration through terminal settlement or handoff. The page offers the existing workspace and directory picker with a machine-specific recovery reason.

## Candidate evidence

An isolated hardware-virtualized BoxLite 0.12.0 test wrote and synced a marker
under `/etc`. Stopping and starting the existing Box preserved it. Removing
that Box and creating a different one from the same OCI image left the marker
absent. Both test allocations were removed. This verifies the current
stop/start and replacement distinction, including the deletion performed by
the maintained adapter.

The isolated #52 PostgreSQL and three-broker Kafka turn-settings scenario
checks the system prompt on Worker recovery, elastic-to-dedicated and
dedicated-to-elastic changes, and a directory-only change on the same
dedicated machine. Completion tests check the retained-directory notice on
both successful and failed tool results.
