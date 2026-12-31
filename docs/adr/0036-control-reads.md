# 36. Keep control requests independent of unrelated work

After a [Continue](0032-pause-cleanup.md) transaction commits, both HTTP and SDK callers mark the scheduler dirty only for a new queued Turn. The existing batched notification can be lost. The scheduler still reconciles from PostgreSQL. The pause identity protects retries.

Read a Session's schedules in one read-only snapshot with active membership, tenant, assignment, retirement and pending history edit checks. A concurrent mutation can become visible on the next read. Keep the Session lock for mutations. After an SSE disconnect the browser probes the same access boundary through progress and gets the new transcript from the stream.

[Stop](0029-stop-settlement.md) can abandon optional catalog reads while the lease and Pi cleanup context remain active. Keep normal Skill prompt discovery on demand. When MCP discovery is skipped or cancelled, still install [receipt handlers](0005-mcp.md) for outstanding operations. Only their original Tasks can receive those results. Discovery grants no authority to dispatch a command.

The read and catalog changes require no schema or wire format change. Deploy or roll back the [queue notification changes](0037-bounded-wakes.md) with their matching trigger and callers.
