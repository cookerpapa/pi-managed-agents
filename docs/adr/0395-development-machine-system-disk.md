# ADR-0395. Development-machine system disk and elastic Workspace

Accepted for the #52 target on 2026-12-06. The system-disk cutover is pending provider qualification. The existing dedicated-machine recovery contract remains in force until that cutover.

## Workspace and working directory

A dedicated development machine owns one persistent system disk and serves as one Workspace. Its stable machine and Workspace identities survive compute replacement. A Session choosing that machine selects its initial working directory. Other directories remain accessible through the Guest under the same execution identity and Linux permissions.

An elastic Workspace owns its volume at `/workspace`. It can be mounted into replacement elastic compute. The rest of the Guest system disk belongs to that physical allocation. A process starts in the selected working directory and can use other paths within its existing Guest permissions. Only files on the Workspace volume carry forward across replacement.

The control side freezes the logical workspace and directory in the Turn. The trusted Worker renders the working directory and storage scope in the existing Pi system section. A change in the logical target warns the model to verify old paths. A directory change on the same target describes the old and new directories. Resource management and the existing Tool Result communicate a physical replacement after dispatch. The Projector, Session history, and model request path gain no physical disk lookup.

## Storage ownership and release

Resource management must hold an opaque disk reference independent of its disposable physical allocation. A replacement opens the same disk after the previous allocation is positively fenced. Release closes physical admission before deleting the disk and settles ownership only on verified deletion. A lost provider reply must never silently substitute an empty disk. The retained image must not carry old provider route or completion authority into the new boot.

Reuse the existing Workspace identity, resource lifecycle, allocation evidence and file-browsing entry points. Migrate any existing dedicated home volume into the retained disk under drained writers and verify the migrated bytes before removing the old mount and dedicated home capacity option. Elastic volumes and their existing capacity and deletion paths continue to own the corresponding files. The flow of conversation history remains independent.

## Build-versus-adopt and acceptance

The pinned Cube source `4411c96ba8658a959de34693f54f4918db2a432f` exposes snapshots as point-in-time objects. Its create-snapshot endpoint delegates to the snapshot service with a name and backend. [Cube snapshot contract](https://docs.cubesandbox.com/guide/snapshot-rollback-clone). BoxLite 0.12.0 retains a local writable disk over stop/start, and documents archive export/import. The maintained adapter removes the disk when deleting the box. [BoxLite 0.12.0 contract](https://docs.rs/crate/boxlite/0.12.0).

Qualify a supported provider operation that lets a new physical allocation open the old writable system disk after sudden loss of the original host. A periodically exported snapshot can restore a saved point. That operation alone does not satisfy the required durability for writes that reached the disk before host loss. The existing `/home/user` data mount remains necessary until actual system-disk recovery and home migration pass.

For each managed backend, acceptance writes files in the home directory and `/etc`, installs a system-wide executable, loses the original compute host, and opens the same disk on a fresh allocation. Verify contents, Linux permissions, that old processes are gone and that a late old writer cannot regain disk access. Exercise release and an uncertain create or delete result. Separately verify two Sessions sharing a machine with different working directories, both directions of switching between elastic and dedicated compute, and rapid directory-only changes. Until qualification, the system section must describe the actual home volume guarantee for dedicated allocations and the `/workspace` guarantee for elastic allocations.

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
