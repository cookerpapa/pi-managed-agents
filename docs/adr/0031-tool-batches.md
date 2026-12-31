# 31. Issue small initial workspace command batches

In an isolated burst of 10,000 single-use leases one backend refused 1,544 preparations with fixed batches of 32. Most numbers were reserved but never sent. Keep the current cap of 262,144 unspent numbers per backend and 128 per lease.

The Worker asks for eight numbers on a new lease, on expiry and after discarding a route. When it uses the last number before its local deadline, the next preparation can carry the optional Boolean hint `refill: true` for 32. The backend forwards the hint once to the owner. This only changes the batch size. The current epoch, lease, deadline, allocation and process boot checks still apply to each send. No command can be retried by refilling. Expiry remains 60 seconds.

A sustained burst of nine calls incurs one extra preparation. Longer bursts still amortize preparation over 32 calls. No additional lookup, timer or shared counter is needed. Deploy senders and receivers together after draining existing requests. For rollback drain both and discard the in-memory grants.
