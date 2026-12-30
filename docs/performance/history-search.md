# Search across hidden matches

The SQL text filter can match a JSON key even when the displayed answer has no matching text. Repeating the ordered query for every 80 candidates repeatedly scanned the same session. The December 23 version requested up to 96 candidates first, then streamed the remaining logical addresses. The current version streams physical candidates in batches of 96 with a transaction-local cursor. The API still filters displayed text and returns at most 30 hits per page. The response cursor identifies the last visible hit.

## Single-session comparison, 2026-12-23

Local PostgreSQL 17.12, 4 MiB work memory, Node 24.12.0, one warm connection. Compare the search function at 47a17f81 against the updated implementation, alternating call order and checking identical results. Times are wall-clock medians for one call, including SQL and rendering, excluding HTTP.

| Query | Returned hits | Samples per version | Previous | Updated |
|---|---:|---:|---:|---:|
| answer | 30 | 9 | 18.4 ms | 19.1 ms |
| absent | 0 | 9 | 15.6 ms | 16.3 ms |
| text | 0 | 5 | 2,191.5 ms | 87.8 ms |

Fixture: one private session with 10,000 synthetic `pi.assistant` Entries numbered 2 through 10,001. Each contains one assistant message with stop reason `stop` and one text part containing `answer `, its decimal ID, a space and 60 copies of `abcdefgh`. Run ANALYZE before comparing. The third term matches every raw record and no rendered text. The initial limit keeps PostgreSQL's small top-N sort available when a page fills immediately.

This is a latency check for one layout. The slow path still scans matching records and can spill a sort to disk. The account integration tests exercise private data, fork visibility and pagination across batches of hidden records.

## Shared history, 2026-12-31

The account service cuts each authorized history range at the page cursor before grouping. It groups identical ranges and orders each physical Entry by its earliest remaining reader, then descending Entry ID. PostgreSQL sorts addresses before fetching bodies. Where the remaining Sessions have no inherited ranges, the query skips grouping.

Each displayed match contributes at least one distinct address. Once 30 distinct Entries match, the first address of every unprocessed candidate sorts after at least 30 hits. Expand only those matches back to authorized Session addresses in the same snapshot and return the first 30. Reader lists never have to be kept per Entry in the API. The next cursor still identifies the last visible hit. The original transcript renderer supplies the labels and excerpts.

Median milliseconds for three alternating calls per version on local PostgreSQL 17 and Node 24.18, excluding HTTP. Compare ba32e8e with the new reader on the [4,096 Entry fixture](runtime-study.md#forks-and-search). Check the entire response including excerpts and cursor. For the independent fixture, each of 64 Sessions has 192 Entries and every eighth is a 2 KiB tool result. Eleven Sessions have an additional visible match for the metadata term.

| Sessions | Query | Before | After |
|---|---|---:|---:|
| 1 | answer | 16.25 | 17.06 |
| 1 | stopReason | 54.73 | 34.52 |
| 16 sharing history | answer | 60.63 | 23.33 |
| 16 sharing history | stopReason | 433.20 | 33.99 |
| 64 sharing history | answer | 96.74 | 25.89 |
| 64 sharing history | absent text | 12.71 | 12.87 |
| 64 sharing history | stopReason | 2,864.34 | 34.32 |
| 64 independent | answer | 35.61 | 30.12 |
| 64 independent | stopReason | 208.72 | 102.65 |

Search can still scan many raw records and sort large candidate sets. This small local test does not predict HTTP latency or bound database work. Validate on larger private accounts before adding a write-time index.
