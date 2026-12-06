# ADR-0396. Session and Workspace ownership

Accepted for #52. A tenant Session has one authoritative row. It keeps its existing product UUID, logical history Flow, agent family and parent call coordinates. The Session owner identity is the user whose authority applies to tools, directories and resource selection. Names and timestamps continue to describe the same Session. A Turn freezes the model and Workspace authorization upon admission.

The Session holds one copy of the model defaults and Workspace settings. Derive the native Session address and child classification from the Session row. Keep the Flow separate from the Session address. Prune, fork, mailbox, directory grants, uploads and schedules keep their existing identities and effects across the drained cutover.

Workspace is the named product resource. The current workspace UUID continues to identify files, bindings and persistent storage. Move the existing display name onto the Workspace. Quota admission counts Workspaces. Move environment and resource references to their actual authority before removing Project rows and their separate identifiers. Preserve old file placement and known storage across upgrade.

The existing HTTP routes and provider payloads that accept `projectId` carry the Workspace ID in the v60 layout. The public Session view derives the field and the environment version view uses an alias for the same key.

A new managed Agent inherits its caller's Workspace. An empty tool grant can still prohibit filesystem calls. Starting a Session or creating a child does not itself allocate compute. Existing messages and resources remain readable under their recorded grants. Explicitly deleted Workspaces are not replaced by a new volume during migration.

Acceptance compares the installed schema, one-row writes, authorization and payloads for fresh root and child creation, manual Fork, mailbox, file access, Session directory, binding, deletion and a drained upgrade. Before any physical maintenance, prove existing resource identity and retention using the maintained release guard.

## Session state and visibility

In #52 v61 the Session row drops `state`, `row_version`, `updated_at` and `pruned_at`. The latest Turn of the writable Flow supplies the public work state. The public activity timestamp comes from `last_active_at`. Mailbox revisions keep their existing authority. A visible Session has a live registration row. The drained upgrade retires any previously hidden rows through the existing Flow detach and collection path so shared Fork prefixes retain their references. Shared readers of the public projection can continue to filter its derived visibility field during the cutover.

## Delegation call identity

In #52 v62 the child Session stores the founding call's source Flow, Entry and block position. The creation transaction checks the native call ID against the assistant's committed tool block. That block retains the ID, so the Session row drops `parent_call_id` after earlier upgrades have resolved the exact position. Navigation, name reuse, and prune selection continue to use the existing positions and request identity.

## Working directory selection and recovery

An elastic Session selects a directory inside its Workspace volume. New Session and rebind use a tenant-authorized Workspace-root listing, including before a Session exists. Selecting a directory does not allocate compute. The Session keeps the selected directory in its Workspace grant and each admitted Turn freezes it.

When a fixed Guest confirms that the selected directory was missing before execution, the Worker publishes the native Tool result, ends local execution before another model request, and publishes a failed work seal. A replacement recognizes the same committed result. The control observer clears the Session grant's `cwd` in the seal settlement transaction if that grant still identifies the failed Workspace and directory. A grant with a null `cwd` waits for selection. The same admission gate covers user, Agent, scheduled and maintenance mail. Rebinding sets a valid directory and makes eligible mail claimable again. The prior path lives in execution history. Remove the stored `workspace_directory_missing` column and derive the read indicator from the grant.
