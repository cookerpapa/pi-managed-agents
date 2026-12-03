# ADR-0388. Read the visible branch for chat history and model context

Accepted for the integrated #52 cutover after v19. Web and Worker resolve the public Session's current Flow and frozen ancestor ranges. Each range has an original source, entry bounds and a Pi commit ceiling. Pruning changes the writable Flow. A manual Fork retains its own ranges when the source Session is removed. [Segment ownership](0362-flat-session-fork-segments.md).

## Web pages

The independent v39 installation supersedes Turn-addressed Web cursors below. History requests use a Session and its opaque message position (`before`, `after`, or `at`). The same position is accepted by manual Fork and prune. Navigation entries carry positions and can page around a visible record. A historical group carries its opening input ID; active controls can separately carry their actual Turn ID. See [the accepted position and Flow contract](0392-session-owned-execution-history.md#web-history-positions).

Page the visible history by message coordinates and the existing record and byte limits. The public client can group entries by `turnId` and address a Stop to a specific Turn. Remove Turn enumeration and header lookups from ordinary transcript paging. Supply adopted prompts, Steers, follow-ups, origin and attachment references with their visible history, including after source deletion. Deliver queued work and control status through their existing observation paths. Reject a cursor from an obsolete Flow after a prune. A compaction marker bounds model input while Web can still page back to the start of the visible branch.

Keep subscribe-before-snapshot and the existing multiplexed Session stream. For stable output, projection commits before Projector settles the corresponding message draft and publishes its display events. Ordinary tool events carry the call identity and display payload. Keep per-viewer transcript reads independent of the number of live tool events.

An adopted input owns its original display text, upload references and schedule provenance. A scheduled steer belongs to its own entry. On the opening input, retain the public Turn position and creation time needed by existing clients. The Worker obtains these in its existing reservation transaction. Adoption clears the transient mailbox copy after projection. A dedicated compact command supplies its own opening record. The control-plane check for a destructive edit stays on the mutation path. The history cursor names the visible Flow, original stream, Turn and committed message coordinate.

## Worker context and cache

Locate the newest visible compaction or reset marker at the requested tail using indexed coordinates before fetching bodies. Apply the range's commit ceiling at marker lookup and body lookup, including when the marker or its first retained entry is in an ancestor. Pi constructs the context from the marker followed by its retained original entries and newer entries, preserving its native edit, reset and tool-result semantics. With no marker the whole visible prefix is eligible. Take a consistent snapshot of the branch and bounds across reads.

Replace the uses of `turns.history_head` together. Ordinary reading uses visible message coordinates. Fork admission and pruning still need the settled boundary and its publication ceiling. Pi needs the correct next object ID and native commit position when writing again. Verify these against committed history on normal continuation, user Stop, empty compaction and takeover. A terminal command's native coordinates can be recorded with its transition under [ADR-0387](0387-compaction-history-and-audit-only-history-edits.md). Remove the field after its readers have been migrated and checked. Keep the existing writer seal format.

Use the existing effective closure ID as the cache version. A Worker advertises tenant, source Flow, version, memory or SSD tier, size class and expiry on its management connection. The scheduler preferentially wakes an available matching holder and falls back immediately. Match the actual claimed input and its expected version before using a complete local snapshot. A missing version or a cache miss uses the cold reader. Dedicated PG requests solely to verify cache advertisements and merging stale snapshots with later Turns are outside this change. A Fork can reuse a confirmed source cache only if it covers the entire requested prefix within the destination's frozen bounds.

Extend normal-completion caching to a Stop handled by the Worker. Reuse it only if that exact Stop won and the cache includes all retained interrupted text and tool settlement. A fault-winning closure or uncertain coverage uses the fault or cold path as appropriate. Scheduler hints cannot promote a losing local finish into accepted history.

For a manual Fork, the effective settlement fixes the native publication ceiling. Freeze the actual Entry bounds on the selected path under that ceiling. A delegated request retains its original request coordinates. The new Flow mints its own documents above the inherited Entry IDs and its inherited allocator floor. Parent-only tasks and unpublished object reservations do not become child objects. Continuing the original physical Session still requires its own Pi allocator position.

The independent Session Worker binds the root conversation from its claimed Turn.
The claim supplies the frozen model, thinking level and environment on first bind
and takeover. The native agent configuration and the adopted input or compact
command identify what Pi has already accepted. Do not allocate a native
`pi-cloud.run` document for that binding. A registered child's frozen Flow
ranges own its context. A proposed delegation must still refer to the model
request that produced it, including when the Worker exits before tool admission.
Qualify this cut separately from recovery of an already admitted tool.

The owner selected native storage records for allocator continuity. At the
original Kafka commit, project Pi's task and submission writes, including
pending and terminal states, as private history in the same transaction as
the entry and its mailbox receipt. Keep their source sequence, write ordinals
and native object IDs. Record conversation and document allocations so an
object with no subsequent chat entry still occupies its ID. Stream deltas,
native usage updates and Inbox payloads retain their existing policies.
These private records stay outside Web transcripts, navigation and forked
model context. Source-flow collection owns their lifetime.

A settled continuation reads the effective seal's native sequence, the
visible compaction marker and the greatest accepted object ID within this
Flow's publication cut. The Flow's inherited allocation floor still applies.
Use the sealed cache version, its native cut and the cache's own coverage and
integrity checks. Drop the terminal Turn history head. A drained upgrade
carries forward the old allocator lower bound for pre-upgrade objects whose
original writes were never projected. Never manufacture historical task data
during this conversion.

Remove the candidate's SQL `runs` view along with the Turn history head.
Worker, Projector, command execution, public reads and stored Fork/collection
functions address the physical Turn when they need execution state. Readers
obtain display coverage from history and configuration from the frozen Turn
snapshot. Preserve original public command IDs and HTTP contracts. A matched
installation must operate with no candidate relation named `runs`.

An independent successor opens its predecessor at the effective fault seal from
the original Turn's accepted object and entry records. The native task supplies
its execution phase, tool order, selected compact range and retry deadline.
Adopted submissions identify the inputs still owned by a generation. The
original intent and the tool-specific reply contract determine what can be
resumed. A sealed fragment contributes only its visible text to recovery.
Both the Worker and Projector obtain the same structural live document at
this cut. Writer closure appends the boundary and any uncovered text. Remove
the per-Turn native handoff column and the in-process family snapshot builder
from the independent serving path. The existing control settlement transaction
and shared draft changelog work have separate acceptance gates.
