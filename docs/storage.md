# Embedding Pi Durable

This prototype runs Pi Durable 1.10.0 with direct PostgreSQL and Kafka-backed implementations of its public `Storage` interface. The PostgreSQL schema follows Pi's SQLite model. Entries are appended, task and submission records hold their latest values, and documents retain bases and deltas according to Pi's document policy. A fork keeps its parent's entry IDs and cutoff.

## Open a Session

Use Node.js 22.19 or later and an existing PostgreSQL database. Use a persistent UUID for each physical Pi Session.

```ts
import { Pool } from "pg";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { migratePostgres, openAgentHarness, PostgresStorage } from "./src/index.ts";

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
await migratePostgres(pool);
const storage = await PostgresStorage.open(pool, sessionId);
const harness = await openAgentHarness(storage, { models, registry }, context);
harness.resume();
```

Supply the model collection and tool registry when opening the Harness, including after a restart. Call `harness.close(context)` before ending the application-owned connection pool.

Pi can submit multiple batches together. Each accepted batch receives its own sequence. Direct PostgreSQL writes lock the Session once per group, stop at the first validation refusal and acknowledge the accepted prefix after synchronous commit. In Kafka mode, two to eight [independent tool checkpoints](adr/0040-parallel-tool-commits.md) already grouped by Pi may share one record. Each part keeps its own sequence, allocation boundary and writes. The Worker applies the group only after acknowledgement and makes the whole group visible before the first receipt. Other batches keep one record each. An uncertain send retires the writer and preserves receipts for previously confirmed batches. The adapter expects one driving Harness per Session. Different Sessions can commit concurrently.

When a commit contains just one document delta, the adapter calls a PostgreSQL function to validate the document, append the revision and advance the Session counters in one round trip after acquiring the lease lock.

The Worker streams text and thinking to Pi and forwards tool calls with the successful final model response. Pi samples partial responses every 250 ms with one commit in flight. A final response bypasses any remaining timer. The Worker publishes previews from committed changes, so Kafka acknowledgment precedes live display in Kafka mode. Projection can still reject a stale writer.

During a round of workspace tools alone, the Worker gives Pi up to 100 ms to coalesce deferred progress with a result. Generation, compaction, nested calls and mixed rounds keep `progress.persistWithinMs` at zero. Task checkpoints and the operation memo still commit before dispatch. See [tool startup measurements](performance/workspace-progress.md).

## Native user mailbox

The host opens the writable Harness and authorizes the user and Conversation. Create a mailbox with that Harness, its storage, and the authenticated user's ID.

```ts
import { createUserMailbox } from "./src/index.ts";

const mailbox = createUserMailbox({ harness, storage, conversation, userId });
const submission = await mailbox.submit({ requestId, mode: "steer", content: "Check the new result" }, context);
const queued = await mailbox.pending(context);
```

Reuse a request ID when retrying the same submission and use a fresh one to send a withdrawn draft again. `pending()` returns the user's queued items in inbox order. Use `move({ id, relativeTo, position }, context)` to place an item before or after another of that user's queued inputs, and `changeMode(id, mode, context)` to switch a waiting input between `steer` and `followUp`. Both changes update the native Inbox inside a Conversation commit. `withdraw(id, context)` uses Pi's native abort and returns the draft on success. An input that Pi has placed is part of the conversation history.

This lower-level interface is available for inputs that already belong to an open, writable Harness. Platform-facing user admission uses the platform mailbox above.
