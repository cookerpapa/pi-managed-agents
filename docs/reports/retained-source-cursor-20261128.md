# #52 retained-source recovery and delayed collection

The independent Session candidate runs the same API, native Pi Worker, real RF3 group consumer and PostgreSQL projector as the serving gate. An owned deterministic model and HTTP MCP server provide repeatable timing. These are correctness experiments on isolated data. The normal serving path retains the durable partition cursor.

## Shared history and retention

Two real Sessions in the same partition produced surviving and disposable history. The disposable Session completed two Turns, a web Fork pinned the first, and a web prune removed the second from the source. A repeated prune with the same operation key returned the original receipt and did not change the collection deadline. Deleting the source twice left one deletion fact. Both the Fork and the prune anchor remained readable. Restarting the command executor before the deadline preserved the removed suffix. The test advanced only the fixture's queue deadlines and restarted the same executor. Its normal maintenance pass removed the suffix, kept the Fork prefix, then collected that prefix after the last Fork was deleted and its grace had elapsed. The edit facts outlived the original Session and Flow. The clock was accelerated; actual wall-clock duration was not seven days.

| What was still stored | Derived next position in partition 3 |
| --- | ---: |
| First Session's completed history | 9 |
| After the disposable Session's two Turns | 26 |
| After the source was logically hidden | 26 |
| After collection, with the first Turn still pinned by a separate Fork | 18 |
| After the last Fork was deleted and collected | 9 |

The test used Kafka DeleteRecords on the disposable topic to set an actual broker low of 23 and end of 26. Given proof from the fixture that the expired prefix had already been projected and reclaimed, a reader starting at 23 fetched three records, 4,037 bytes. The candidate’s normal recovery calculation rejects this derived PG head with `Required projection suffix is unavailable`. A low of 23 and PG head of 9 alone cannot distinguish a deliberately collected prefix from lost, unprojected history. Do not silently clamp an unexplained gap. One follow-up to evaluate is retaining the highest *proven removed source position* in a collection receipt, co-committed with physical deletion. That value describes previously projected facts; a PG edit cannot invent a Kafka position from the broker end. This experiment does not establish sufficiency for other causes of retention gaps.

In two additional derived-head checks, the Projector was killed with an unfinished response. Following an interleaved neighbor's completed Turn, a fresh SSE attachment recovered 112 bytes including the previously observed 48-byte prefix while the Worker was suspended. Killing the Projector and then the Worker also allowed a replacement Worker to finish the same Turn, with one final answer and a terminal display position of 46. These use the candidate's existing native recovery and fault handoff. They do not simulate loss of unflushed PG WAL.

## The in-flight PG transaction

A PostgreSQL advisory-lock fault hook delayed an actual submitted assistant-message projection at Kafka offset 7 before its first ownership mutation. The harness suspended the original Projector process without cancelling its database backend. A second Projector took the partition in the same Kafka consumer group and advanced the same active writer's Pi state to commit 18. The second MCP call was held at the owned server. The harness released the PG hook while the first Projector remained suspended. No body, writer identity or commit was forged.

| PostgreSQL arm | Old statement's Pi commit | Pi commit before releasing it | Pi commit afterwards | PG outcome | External MCP calls at observation |
| --- | ---: | ---: | ---: | --- | ---: |
| Existing durable cursor and ordered compare | 8 | 18 | 18 | covered | 2 |
| Retained source head alone | 8 | 18 | **8** | applied | 2 |
| Retained source head plus assignment guard | 8 | 18 | 18 | obsolete | 2 |

The measured field was the Pi submission number in the platform-built Projector checkpoint (`turns.projection_state.seq`); its companion restart position also regressed. This checkpoint helps rebuild the Projector’s in-memory view. The separate `native_work_handoff` is written at fault closure for a replacement Worker. All three arms retained the checkpoint UPDATE alongside message insertion. The append-only body path in the target design has to be evaluated with its corresponding recovery readers before this result can inform the choice of a partition guard. The experiment did not observe a duplicated chat message or a second execution of an already-issued command. Worker fencing cannot distinguish these two Projectors handling the same valid Worker incarnation. Checking Kafka ownership in JavaScript after awaiting the DB call cannot undo a transaction that PG already committed.

For these fixtures every canonical message insert received its actual topic, partition and source offset from the installed projection function. The derived query takes max+1 across retained message rows and existing terminal source evidence. The candidate's current physical seal still lives on the Turn. The control arm used the existing ordered projection function. In the derived arms the fixture removed its per-batch cursor lock, comparison and writes and replaced the cursor table with the derived view. Legacy bootstrap insert/advance requests are inert on that fixture view. This proves the specific race and the amount of retained broker data, not end-to-end elimination of SQL calls or a throughput gain.

The third arm uses a shared transaction-level advisory lock and checks a PG ownership token inside the existing projection call. The replacement acquires the exclusive lock and changes the token once for the tested partition. The experiment uses fixed identities for the two processes. Formal integration would need assignment-scoped tokens, verified issuance and invalidation, PG crash/reconnect coverage, protection on non-native boundary paths, and performance measurements. The existing Kafka dispatch permission for external side effects remains independent. Do not enable the unguarded arm.

## Repeat

Run each command serially against the same independent Session images using the [serving setup](independent-session-serving-20261127.md#reproduce).

```sh
node --import tsx scripts/run-independent-session-serving-check.mjs <tag> --load --cursor-gc
node --import tsx scripts/run-independent-session-serving-check.mjs <tag> --load --cursor-owner
node --import tsx scripts/run-independent-session-serving-check.mjs <tag> --load --cursor-owner --derived
node --import tsx scripts/run-independent-session-serving-check.mjs <tag> --load --cursor-owner --derived --assignment-guard
node --import tsx scripts/run-independent-session-serving-check.mjs <tag> --load --stream-replay --derived-source
node --import tsx scripts/run-independent-session-serving-check.mjs <tag> --load --stream-handoff --restart-projector-first --derived-source
```

The SQL hooks, cursor view, lock injection and ownership comparison are installed only by the isolated check. Queue deadlines, audit records, due-work collection and reference validation are normal candidate code.
