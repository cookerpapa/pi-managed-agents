# 57. Publish files on a verified shared volume

When another compute backend owns a ready sandbox, file and workspace Skill publication may use the same storage pool. Require the original allocation and instance, current owner, verified pool and volume receipt, a live workspace, no outstanding recheck and the existing cross-client storage lock. Keep validation before final publication. Never create an empty replacement for an unavailable volume.

Cold preparation and retirement retain their existing ownership rules. A file service cannot run a command, register a Turn use, renew compute or retire a peer's allocation through this path. The [storage coordination tests](0033-storage-coordination.md) remain mandatory for shared mounts. Deploy the binding function and file service together under drain. Rollback restores the prior binding check and binaries with the same storage receipts.
