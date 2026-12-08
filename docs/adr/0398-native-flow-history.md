# ADR-0398. Keep retry decisions and the root conversation in native Flow history

The #52 Projector stores the original Pi Task transition for model generation and automatic compaction, including the attempt and the earliest retry time. Worker handoff restores that transition from `pi.native` after the effective seal. Remove the second retry row and its index. The original Flow, commit and ordinal address remains the replay identity. A repeat of that address must have the same payload. A subsequent Task transition has its own native commit.

An independent Flow has one Pi root conversation. Retained history and Fork boundaries identify the source Flow and its message position. Before removing copied conversation columns, verify that every existing assigned conversation in the affected storage is the root. The storage adapter supplies the root number where required by the Pi SDK and rejects writes for another conversation.

The v72 installation stores the original Agent Document ID inside the `pi.agent` payload, including retirement records. Configuration lookup and collection identify those rows by role and use the existing Flow and native position. The drained migration wraps the original document text in place and keeps its message coordinates. Retaining the text preserves escapes such as NUL and unpaired UTF-16 surrogates. Replay compares the outer payload as JSON and preserves the original document text.

The v73 installation derives the next Pi object number from retained native writes and Entry identities at the requested cutoff. Conversation loading keeps its compaction boundary. Numbering includes Task, Submission and Document identities that can outlive that boundary, as well as the existing inherited Flow and Inbox floors. The drained migration checks that the native payloads reproduce the old per-commit maxima before removing the column and index.

The v74 installation indexes compaction and reset Entries by their storage role. Context readers select the last visible marker and decode its original head. The old world document address is derived from its retained native creation and retirement writes. Upgrade compares reconstructed heads and world addresses with the old values before dropping the columns.

The v77 installation records the admitted Session fencing generation on every
message, including normal and interrupted text, tool intent, and maintenance
boundaries. Projector cold admission uses the latest effective history for the
writable Flow and the Session's prune records. A late seal is evidence for the
observer and cannot change which writer generation is open. Source replay uses
the retained Session log and shared draft coverage.

A history seal is unique by Session and generation. The observer resolves that
pair to the original control-plane lease when settling the seal. The drained
upgrade backfills generations from the original stamps and seals, then removes
the three copied writer columns. Existing history coordinates stay stable.

The v78 installation stores input identity, input presentation and retained
attachment references in the message content. The reserved platform metadata
member precedes the original native JSON. Its decoder leaves the original
native value intact, including escapes that PostgreSQL jsonb cannot preserve.
Readers can extract platform metadata without converting the native body to
jsonb.

Projection captures input presentation in the history INSERT. It retires the
input-stamping and attachment-validation triggers and the extra unique
mail-to-entry index. Pi submission identity and native position replay govern
adoption. Attachment downloads still follow visible Flow ranges and the
attachment reaper still honors retained references. Navigation pages adopted
inputs by history position and obtains the preview from the retained original
text or the native Entry. The drained upgrade preserves message positions,
input presentation and attachment reachability when removing the four columns.

The v79 installation retires the public reuse-upload operation and its composer
action. A fresh input in an independent Session takes an available upload ticket
under the existing admission transaction. A retry uses the ticket already
attached to its original mail. Returning an unread draft releases its ticket.

History attachment positions replace the old input-only attachment index.
Projection registers each referenced object at its message's native position in
the same transaction as the message insert. The drained upgrade moves existing
input and tool history references into that relation. Browser downloads intersect
attachment positions with the existing visible Flow ranges. Physical message
deletion cascades to its attachment positions, and the attachment reaper checks
the resulting references and existing upload pins before deleting object bytes.
These paths use structured positions and object IDs. Native attachment payloads
and input presentation remain available to the Pi and browser history readers.

For v80, independent Session snapshots reconcile PostgreSQL history and live
presentation by Kafka source position. A presentation boundary comes from
ordinary adopted inputs, official answers, Tool requests/results or effective
seals in the writable Flow. Quiet native Task or document rows do not cover
live output. Projector capture preserves the source positions of compacted
live spans. It subscribes before reading history and retains the ordered prefix
and reconnect rules for SSE. The fixed Pi generation writes a final answer
before streaming the successor request's draft in a separate commit.

Retire the display coverage column and its ordinary projection writes. Seal
payloads preserve the sequence of their own presentation boundary for terminal
rendering and Worker handover. Fork ranges use their recorded Kafka cut,
including the existing within-record ordinal for history entries. A partial
Fork marker identifies an open history group. It need not carry a display
watermark for clipping.

The v81 installation creates a separate PostgreSQL counterpart to Pi Durable
1.0.0's SQLite `tasks` table for schema and index comparison. It keeps the
seven columns, the ID primary key and the five secondary indexes in the same
column order. PostgreSQL uses signed bigints for the native IDs and keeps the
serialized record as validated JSON text. The table starts empty. The Session
runtime and recovery continue to use the existing projected native history.
