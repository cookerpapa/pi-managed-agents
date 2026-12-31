# 33. Serialize workspace publication and deletion at the storage pool

Accepted 2026-12-31. Amends the [file lock](0004-workspace-sandboxes.md) and [cleanup](0030-sandbox-recovery.md) decisions.

A ready sandbox can retire during an admitted upload. A first volume preparation can outlive its PostgreSQL connection. In either case another manager could see no allocation and clear ownership while the first writer still had work to do.

Reuse the Linux file lock on a stable private file in the verified pool root, outside all volumes. Require cross-client exclusion on shared mounts. Every manager uses this lock even with the browser service disabled. Keep the descriptor through first preparation, workspace file or Skill publication, orphaned upload recovery and volume removal. Publication helpers inherit it. After locking, check the original allocation or deletion eligibility in PostgreSQL. A busy lock defers cleanup. Keep the database advisory lock for provider reconciliation. Ordinary tool delivery and network transfer take no storage lock.

Before sending a CephFS subvolume create, sync a private intent in the same pool. Remove it only after confirmed initialization. An outstanding intent blocks another create and ownership release, including on a missing subvolume. Under drain, verify the exact request has finished, reconcile its physical result and only then remove the intent. Local directory preparation has no remote sender.

Drain all old managers and publication helpers before upgrade or rollback. Reconcile uncertain creates first. Preserve lock files across restarts. A backend-local lock directory cannot exclude another host. No schema, Guest or command protocol change.
