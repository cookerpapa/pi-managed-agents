# 54. Collect released history one page at a time

2027-01-02. Extend [source rotation](0024-history-sweep.md). Keep each edit's original list of released sources. No edit takes new locks on shared ancestors to announce GC. A partial index and keyset pagination select up to 512 completed receipts in completion order. Group their sources in the existing maintenance process. Busy or locked sources must not hide a later page. No persisted collector cursor.

Each source gets a fresh repeatable-read transaction and the existing eligibility, fence, latest references and pair checks. Charge marker updates to the same row budget as history removal. Clear only matching request and member keys from the selected page, including the original completion timestamp. A new release, a crash or an unprocessed portion remains discoverable. Retry a source with more work after the pass. Older than seven days, a fully drained receipt group can expire in a separate transaction. Preserve complete request groups even when one group alone exceeds the normal purge allowance. Do not hold a Session lock while purging.

Stop the maintenance timer during deployment. Reverting the collector requires no data conversion. The new partial index can be dropped after rollback.
