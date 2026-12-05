# Session clients

On #52 the live snapshot and `session.work` supply the Session phase, ordering revision, writable Flow and Kafka source offset. Independent SSE frames supply their applied positions to `onOutput`. Capture the live position at click time, including terminal events. Scrolling back through history leaves the live position alone. Submit `PiCloudApi.stopSession(sessionId, {historyFlow, offset})`, or POST a JSON body such as `{"position":{"historyFlow":"…","offset":"101"}}` to `/v1/sessions/{sessionId}/stop`. Use -1 before the first record of a writable Flow. The request requires no click key. Kafka acknowledgement returns HTTP 202 with the server command receipt. A stale position with a prior accepted Stop can retrieve that receipt. A stale first click, an obsolete Flow or an impossible future position yields a conflict. A schedule Stop also carries its schedule ID and the position returned with that execution. A reconnecting client can refresh from SSE or `GET /v1/sessions/{sessionId}/work-status`.


In the #52 v44 candidate, accepting an opener returns its input ID and Turn ID before any Worker starts. The timeline can display this work as awaiting a Worker. A later steer or follow-up sent to a busy Session is queued in the mailbox and may have a null Turn ID until adoption. SSE read receipts follow ordered control settlement. An idle manual compact gets its Turn ID at registration and can still be withdrawn before a Worker claims it. [Turn admission](reports/independent-session-cutover-plan-20261128.zh.md#v44-控制面建轮与配置冻结).


## Independent Session history pages

The independent response carries ordered `timeline.records`. Each durable item has a history cursor, and the optional visual headers describe the adopted input. The shared renderer uses those headers to display a conversation; retrieval, search, Fork, schedule links and resuming reading use message positions. Source Flow and branch positions remain valid for a retained Fork after collection of the source Session. `session.output` carries a position-bearing SSE cursor and the adopted opener; `session.input.placed` carries an observed input. The SDK delivers these as `onOutput` and `onObservedInput`, both with an explicit `openingInputId`. An output before an adopted opener can have a null section. Legacy family events retain the separate `onEvent` and `onInputPlaced` callbacks. The independent wire omits the execution Turn and the family `turns` collection. An Agent letter appears with the Agent source after synchronous settlement. Reconnection or a delayed placement can replace the current window with an ordered snapshot.

The sidebar posts `{operationId, action, scope}` to `/v1/sessions/{sessionId}/management-actions`. Use `stop/subtree`, `resume/subtree` or `resume/session`. Keep the same operation UUID on uncertain delivery. Stop returns HTTP 202 after durable admission of the complete target set; each target then settles on its own partition. Resume returns HTTP 200 after the pause changes commit. The receipt identifies the selected sessions, including when no session needed action. Manual Forks form independent families. Individual chat Stop keeps its separate applied-position contract.

## Compaction receipts in the independent Session candidate

Submit a manual compact command at `POST /v1/conversations/{session}/compact` with an idempotency key. An idle Session immediately returns a durable `commandId`, `queued`, a native sequence of zero, and null Turn and Run IDs. During an active chat the command stays queued through the current tool round or text response. At the tool boundary the Worker ends foreground generation before summarizing. A final text response also allows command adoption. Intermediate text blocks and progress events do not acknowledge adoption. A maintenance Turn can finish with `no_op` on short history or `applied` after its summary enters the context.

The v22 Session stream includes the latest command in the opening snapshot's `compact` field, or null for an empty command history. The SSE event `compact.updated` carries `{type: "compact.updated", command}`. SDK consumers use `onCompact`. Cursor resume also delivers the latest known outcome even if the transcript has no new events. A mailbox position distinguishes adjacent commands. Within a command the native sequence orders task and summary placement observations. The exact lookup at `GET /v1/conversations/{session}/compact/{commandId}` remains available for an explicit read or an uncertain request.

A client can withdraw a pending command with `POST /v1/conversations/{session}/compact/{commandId}/withdrawal`. This returns the current command resource. If claim won the race, only stop its returned Turn as a dedicated command when `initialOperation` is true. Retries of a submission use the same idempotency key and instructions. [ADR-0386](adr/0386-queued-session-compaction.md).


The #52 candidate returns adopted inputs as the conversation tree's navigation entries. Each entry identifies its sender class, Turn and exact native Entry. The optional branch `answerAnchors` contains the sealed answer IDs used by Fork and prune actions. Before placement a human input appears in the editable queue. Stop returns unplaced human input to the composer and holds unread Agent mail until a human starts another Turn. [Candidate contract](adr/0369-placed-input-navigation.md).

`@pi-cloud/session-client` owns the existing public Session HTTP methods,
snapshot-first SSE, Session state reducer and uncertain-submission identity.
It is shared by the web application and non-browser clients under ADR-0321.
It has no DOM, React, Pi, database, Kafka or device execution dependency.

```ts
import { SessionApi, createInitialSessionView, sessionViewReducer } from "@pi-cloud/session-client";

const api = new SessionApi(fetch, accountToken, "https://agents.example.com");
const connection = new AbortController();
let state = createInitialSessionView();
await api.streamSession({
  sessionId,
  signal: connection.signal,
  onSnapshot: ({ conversation }) => {
    state = sessionViewReducer(state, { type: "conversation.loaded", conversation });
  },
  onEvent: (event) => {
    state = sessionViewReducer(state, { type: "stream.event", event });
  },
  onStatus: (status) => {
    // Display connection status using the application's own UI.
  },
});
```

The application supplies its existing authorized account token or authenticated
fetch implementation. A browser using same-origin cookies needs neither an
explicit origin nor a token. No token is persisted by this package. Abort the
connection signal to disconnect that client; explicitly call `cancelTurn` for
Stop. Disconnecting does not send a mutation or affect another subscriber.

The server joins PG history and the current Projector view. Every stream starts
with one replacement snapshot; clients receive subsequent events from that
point. Reconnect uses the same snapshot-first contract. Native storage and Kafka
positions are not public client responsibilities. Older history is retrieved
through `getConversation` with the existing bounded history query.

`ComposerSubmission` preserves an uncertain submission's idempotency key and
local feedback. Platform-local draft persistence, uploads, text selection,
scrolling and animations remain application responsibilities. Existing native
steer/follow-up, queue editing and returned-input APIs are shared without adding
a second queue. Run/Tool observations remain disposable stream data.

This package does not install a desktop application or expose a user's computer
for Tool execution. Cloud Workers retain the Agent loop; device transport is a
separate explicit integration tracked by #38.


## Independent Session placement receipts

The segmented queue snapshot includes latestRead, either null or the authenticated sender’s latest canonical input ID, Turn ID and initial-message flag. Initial queue items carry initialTurnId, which may differ from the stable input ID. The client reconciles snapshots using the monotonic queue version. Committed outstanding input is delivered. A placed canonical user Entry is read.

The Session SSE stream emits input.placed after accepted PG projection, with the Session, Turn, stable input ID, canonical Entry ID and commit sequence, initial flag, original text and upload metadata. Subscribers can render a follow-up immediately and refresh the sender-scoped queue snapshot. Reconnect recovers from canonical history and the queue. The observation uses the existing ordered SSE connection and does not advance its Kafka/display cursor. [Decision](adr/0376-direct-turn-claims-and-fork-locality.md).
