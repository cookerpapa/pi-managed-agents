# Search across hidden matches

The SQL text filter can match a JSON key even when the displayed answer has no matching text. Repeating the ordered query for every 80 candidates repeatedly scanned the same session. Search now requests up to 96 candidates first. If those do not fill a page, a transaction-local cursor streams the remainder in batches. The API still filters displayed text and returns at most 30 hits per page. The response cursor identifies the last visible hit.

## Single-session comparison, 2026-12-23

Local PostgreSQL 17.12, 4 MiB work memory, Node 24.12.0, one warm connection. Compare the search function at 47a17f81 against the updated implementation, alternating call order and checking identical results. Times are wall-clock medians for one call, including SQL and rendering, excluding HTTP.

| Query | Returned hits | Samples per version | Previous | Updated |
|---|---:|---:|---:|---:|
| answer | 30 | 9 | 18.4 ms | 19.1 ms |
| absent | 0 | 9 | 15.6 ms | 16.3 ms |
| text | 0 | 5 | 2,191.5 ms | 87.8 ms |

Fixture: one private session with 10,000 synthetic `pi.assistant` Entries numbered 2 through 10,001. Each contains one assistant message with stop reason `stop` and one text part containing `answer `, its decimal ID, a space and 60 copies of `abcdefgh`. Run ANALYZE before comparing. The third term matches every raw record and no rendered text. The initial limit keeps PostgreSQL's small top-N sort available when a page fills immediately.

This is a latency check for one layout. The slow path still scans matching records and can spill a sort to disk. The account integration tests exercise private data, fork visibility and pagination across batches of hidden records.
