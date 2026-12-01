# ADR-0388. Read the visible branch for chat history and model context

Accepted for the integrated #52 cutover after v19. Web and Worker resolve the public Session's current Flow and frozen ancestor ranges. Each range has an original source, entry bounds and a Pi commit ceiling. Pruning changes the writable Flow. A manual Fork retains its own ranges when the source Session is removed. [Segment ownership](0362-flat-session-fork-segments.md).

## Web pages

Page the visible history by message coordinates and the existing record and byte limits. The public client can group entries by `turnId` and address a Stop to a specific Turn. Remove Turn enumeration and header lookups from ordinary transcript paging. Supply adopted prompts, Steers, follow-ups, origin and attachment references with their visible history, including after source deletion. Deliver queued work and control status through their existing observation paths. Reject a cursor from an obsolete Flow after a prune. A compaction marker bounds model input while Web can still page back to the start of the visible branch.

Keep subscribe-before-snapshot and the existing multiplexed Session stream. For stable output, projection commits before Projector settles the corresponding message draft and publishes its display events. Ordinary tool events carry the call identity and display payload. Keep per-viewer transcript reads independent of the number of live tool events.

## Worker context and cache

Locate the newest visible compaction or reset marker at the requested tail using indexed coordinates before fetching bodies. Apply the range's commit ceiling at marker lookup and body lookup, including when the marker or its first retained entry is in an ancestor. Pi constructs the context from the marker followed by its retained original entries and newer entries, preserving its native edit, reset and tool-result semantics. With no marker the whole visible prefix is eligible. Take a consistent snapshot of the branch and bounds across reads.

Replace the uses of `turns.history_head` together. Ordinary reading uses visible message coordinates. Fork admission and pruning still need the settled boundary and its publication ceiling. Pi needs the correct next object ID and native commit position when writing again. Verify these against committed history on normal continuation, user Stop, empty compaction and takeover. A terminal command's native coordinates can be recorded with its transition under [ADR-0387](0387-compaction-history-and-audit-only-history-edits.md). Remove the field after its readers have been migrated and checked. Keep the existing writer seal format.

Use the existing effective closure ID as the cache version. A Worker advertises tenant, source Flow, version, memory or SSD tier, size class and expiry on its management connection. The scheduler preferentially wakes an available matching holder and falls back immediately. Match the actual claimed input and its expected version before using a complete local snapshot. A missing version or a cache miss uses the cold reader. Dedicated PG requests solely to verify cache advertisements and merging stale snapshots with later Turns are outside this change. A Fork can reuse a confirmed source cache only if it covers the entire requested prefix within the destination's frozen bounds.

Extend normal-completion caching to a Stop handled by the Worker. Reuse it only if that exact Stop won and the cache includes all retained interrupted text and tool settlement. A fault-winning closure or uncertain coverage uses the fault or cold path as appropriate. Scheduler hints cannot promote a losing local finish into accepted history.
