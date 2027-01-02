# Mixed Agent Loop benchmark

This test drives a pinned Pi Durable Harness, authenticated HTTP and SSE, the actual scheduler and fence publisher, one Kafka producer per Worker, partition projection, the sandbox service and platform command delivery. The model endpoint streams synthetic OpenAI Responses events. The provider at the Guest boundary returns generated results and simulated delays. It never runs a shell command or opens a user workspace. It does read the storage manager's synthetic mount probe. The test has no upstream model key.

## Run on an isolated host

Use Node 24.18, the project lockfile, PostgreSQL 17 and three Kafka 4.1.1 brokers on loopback. Run `npm ci` from the repository root. Give the disposable PG role permission to create databases. Point `PMA_TEST_DATABASE_URL` at its administrative database and set `PMA_TEST_KAFKA_BROKERS` to the three test addresses. Each invocation owns one random database and topic and removes both at exit. Never use a shared development or production instance. The WAL counter is cluster-wide.

```sh
node test/mixed-load/run.mjs --sessions 20 --pace 0.1 --seconds 15 --ramp 1 --warmup 2 --out /tmp/pi-smoke
node test/mixed-load/report.mjs /tmp/pi-smoke
```

For a comparison around the [group size limit](../../docs/adr/0040-parallel-tool-commits.md), use one round of parallel reads per simulated task. Include a single read as the baseline.

```sh
node test/mixed-load/run.mjs --profile inspect --read-widths 1,9,10,17 --sessions 32 --seconds 60 --out /tmp/pi-widths
node test/mixed-load/report.mjs /tmp/pi-widths
```

Choose a new output directory per run. The driver writes synthetic Session IDs, aggregate resource observations and timing metadata. It keeps credentials and simulated message bodies out of the event files. Allow room for event files, PG and three copies of each Kafka partition. Report generation reads the traces into memory after the load stops. Running it on the same host during another test can interfere with CPU and disk measurements.

### Sustained continuations

For the [30-minute run](../../docs/performance/sustained-mixed-load.md), leave arrivals at zero so the driver sends new work to the same parents after each settlement. Keep the default model speed. Use the same release for the driver, Worker and Projector.

```sh
node test/mixed-load/run.mjs --sessions 256 --workers 1 --slots 256 --seed baseline \
    --history growing --late-replies --warmup 20 --seconds 1800 --out /tmp/pma-soak
node --max-old-space-size=10240 test/mixed-load/report.mjs /tmp/pma-soak
```

The report reads individual lines so that one Worker trace can exceed the Node string limit. It still retains parsed events for matching and exact quantiles. The larger heap allowance applies only to the offline analyzer. On a run that settled despite a role error, keep the driver's failure status. If `final.json` exists, run the report separately. When a final count or runtime check fails, the analyzer saves `report.failed.json` with the failed check, observed tool Task transitions, and the role and relative time of each runtime error. It still exits with a failure. A Stop may race the final model event or interrupt a Task before Guest delivery. Check the Session timeline before interpreting differences between proposed calls, native Tasks, results and Guest starts. Only a passing run produces `report.json`.

| Control | Meaning |
|---|---|
| `--sessions` | Initial parent Sessions, default 256. Each gets a real Turn. |
| `--workers`, `--slots` | Worker process count and slots per Worker. Default one process with capacity for all initial Sessions. |
| `--initial` | Adaptive initial target and minimum for each Worker. Defaults to its fixed slot limit. |
| `--hold-ms` | Ordinary wait residency after Pi sleeps, default 0. |
| `--memory-mib` | Worker RSS budget for admission, default 4096 MiB. This does not configure an OS memory limit. |
| `--burst` | Hold early model responses until one second into the measurement, then emit eight tokens plus the planned calls without pacing. Suppresses extra user actions. Check the response count and actual release spread. |
| `--projectors` | Consumers sharing 12 partitions, default two. |
| `--ramp`, `--warmup`, `--seconds` | Initial admission spread, extra time before measurement, and measurement length in seconds. Defaults are 6, 15 and 180. |
| `--rate` | With zero, poll every 250 ms to continue idle parents in their existing Sessions. Team parents run one delegation task and can be woken by child mail. A positive rate disables the refills and schedules that many new parent Sessions per second independently of completions. |
| `--lifecycle` | Include paired SDK devices and scheduled continuations. See [the lifecycle mix](#lifecycle-mix). |
| `--fault`, `--fault-at` | Inject one [isolated failure](FAULTS.md) and use the separate fault report. |
| `--profile` | Isolate chat, inspect, change, build or team. The device and reminder profiles automatically enable lifecycle support. Default population shares are 20%, 30%, 30%, 15% and 5% of initial parents and separately of scheduled arrivals. Child Sessions are additional. |
| `--read-widths` | With `--profile inspect`, rotate a comma-separated list of widths from 1 to 32 across Sessions and successive tasks. Without this option the original mixed round sizes and delays apply. |
| `--history` | `mixed` shuffles the depths independently. `growing` introduces longer histories later to exercise cold opens. The isolated single-profile runs default to growing. |
| `--seed` | Reproduce profile, generation and command plans. Scheduling, UUIDs, interruption, timing and the number of warm refills vary. |
| `--viewers` | Fraction of initial parents selected for live SSE, default 0.25. A subset reconnects. |
| `--pace` | Scale simulated delays. Use 1 for measurements. |
| `--late-replies` | Inject a Guest that can outlive the ordinary command deadline. By default long Bash calls request up to 600 seconds and the simulated provider observes the supplied timeout. |

## Lifecycle mix

```sh
node test/mixed-load/run.mjs --lifecycle --sessions 512 --workers 4 --slots 160 \
    --history growing --late-replies --seed baseline --ramp 10 --warmup 20 --seconds 1800 --out /tmp/pma-life
node --max-old-space-size=13200 test/mixed-load/report.mjs /tmp/pma-life
```

Initial parents are 30% change, 20% inspect, 15% build, 10% team, 10% personal device, 10% chat and 5% reminder. An idle team parent waits for its children. Reminder Sessions wait for scheduled mail. Counts describe offered work. Check actual running Turns and occupied slots before comparing runs.

Each personal device pairs once through the account API. The driver connects a synthetic sensor via the real Device SDK. The gateway shares the API process with seven general and three admission connections. The model simulator holds the first response until the Session receives its grant. Each new device job selects the sensor before invoking its named action. The action returns 128 bytes after 450, 490, 499, 500, 501, 510, 550, 3000 and 15000 ms in successive calls. These waits use wall time even when `--pace` speeds up the model. The driver releases waits at drain.

The report joins each device execution to a gateway decision and a native Task result by Session and Task ID. `lifecycle.devices` groups by requested delay and counts actual inline and pending decisions. The latency from sensor completion to Worker result ACK includes delivery, any wake, Pi processing and publication. Only complete samples inside the measurement window enter these groups. The integrity checks include warmup and drain.

In windows of at least 15 seconds, each initial reminder Session receives three independent one-off schedules at 20%, 50% and 80% of the measured period. Burst mode suppresses scheduling. The report checks handed-off mail and measures the first new claim after each due time, before the next due time or end of measurement. A busy Turn can adopt a reminder without a new claim.

## Workload and interpretation

Seeded native histories come from previous Pi tool conversations, copied into each disposable Session before it receives mail. Depths are 0, 4, 14, 30 and 74 prior tool results with shares of 30%, 35%, 20%, 10% and 5%. The model reports input usage using HTTP bytes divided by four, so compactions exercise the real SDK policy with approximate token counts. Simulated thinking adds time before the first output. The model receives the complete request body but does not infer from it. Real model quality, external network latency, sandbox boot time and CPU consumption inside a Guest are outside the test.

The model issues short and long responses, parallel reads, edits, writes, builds, image reads and two child delegations with explicit replies. Steer, follow-up, Stop, timers, history Fork and viewer reconnects are synthetic user actions. In the default mix, schedules are enabled in windows spanning at least 45 seconds including ramp and warmup. Fork probes create idle branches. A Session selected for timed mail is excluded from these probes so that the driver cannot reopen it between sampling idle state and requesting a Fork. HTTP conflicts still fail the run. The app always accesses the test API on localhost. Roles share the host, and the scheduler and fence publisher share one test process.

At the end the simulator finishes pending operations early and answers new requests immediately so the test can verify settlement. The accelerated drain cannot establish a natural recovery time. Tool duration uses completed samples. Unfinished tool calls are counted separately. Model wait, streaming, Guest execution and Storage time are Session-seconds clipped to the window. Parallel calls within one Session are unioned in each category. Categories can overlap, particularly storage and streaming.

- `postToClaim` runs from the initial HTTP call through Worker claim. `matureToClaim` covers independent arrivals scheduled at least 30 seconds before the end, from planned arrival to first claim. Inspect `maturePending` and `unclaimedAtEnd` alongside the percentiles. Claims made during drain can bias whole-run figures.
- `commits` counts Storage calls. `logicalCommits` and `logicalCommitsPerSec` count individual Pi commits. `records` and `publishedPerSec` count physical Kafka records. Each [tool group](../../docs/adr/0040-parallel-tool-commits.md) contributes one Kafka position and two to eight Pi commits. A parking marker contributes one position and zero commits.
- Across the whole run, `totals.projectorInputCommits` counts logical commits in consumed records. `totals.projectedCommits` measures PostgreSQL's actual `next_seq` increase per Session, summed after drain. Seeded roots start at their sequence after direct fixture writes. Other Sessions, including children, start at 1. The report checks each Session against both Storage receipts and publications. An ignored obsolete group contributes only to input. An unexpected handoff or extra direct write fails the normal run. Archived runs without sequence snapshots omit the PostgreSQL count.
- `commitMs` measures Pi's entire storage call. `publishMs` measures one physical publication through the JS delivery callback. `visibleMs` measures from the same publication start until PG returns the partition transaction. `ackToProjected` subtracts Worker-observed publication time and can be negative if the JS callback was delayed.
- `toolStart` measures from completion of the simulated model stream to entry into the simulated Guest. This includes routing, storage commits, binding, queueing and parallel tool dispatch. `stop` ends at the HTTP response. Neither measure includes the full time until user-visible completion.
- `all.toolStartByWidth` groups those Guest starts by the number of calls proposed in one response. Each width's `last` distribution includes one maximum per response where all calls entered the Guest in the measurement window.
- The driver verifies every scheduled primary Session is claimed, no lease generation unexpectedly changes, and outstanding work, mail, operations and projection lag drain. The report checks published positions, tool-result counts, duplicate Guest keys, refusals and runtime errors. Inspect `diagnostic` for tool error timing. Temporal correlation alone does not prove the cause of a tool failure.

Use the [measured baselines](../../docs/performance/mixed-load.md) for the parameters behind the examples.

The [capacity study](../../docs/performance/worker-capacity.md) includes commands for the adaptive and burst cases. The per-Worker report includes the target and the maximum sampled total of active plus reserved slots. `fastReclaims` counts confirmed parks in the measurement followed within 500 ms by another claim of the same Turn, also inside the window. The burst report measures Guest starts for calls in the held responses, commits started during the first two seconds and commits after five seconds.

## Tool acceptance

See the [controlled Stop results and sustained retest](../../docs/performance/tool-trace-and-soak.md).

Runs with `toolTrace: 1` in `run.json` collect an identity trace in the benchmark processes. No application table or Kafka value changes. Model proposals carry the simulator key and the Responses call ID as represented by the pinned Pi adapter. The Worker extracts references from the original acknowledged Storage writes. It records no tool arguments or result bodies.

- Match proposals to Assistant Entries by Session and call ID. Match pending and terminal Task updates by Session, call ID, Task ID and Assistant Entry ID. Require the terminal outcome to reference the actual result Entry in the same Kafka record. A parallel batch may finish in any order.
- Match workspace executions to the proposal by its unique simulator key and tool name. Platform commands use the same Task and result checks and never enter the simulated Guest.
- An accepted Stop must target the Turn that owned the model request. Confirm the interruption in the native history for that Turn. Only an unadopted final response with no Guest or Task evidence can count as `beforeTask`. For `beforeGuest`, require a matching error result, no Guest execution and either an aborted Task or a completed Task with separate evidence of local send prevention or stopped admission. The benchmark observes the workspace channel directly and stores only the decision, Session, Task and call IDs. The `refused` count is a subset of `beforeGuest`. A Stop next to an unrelated discrepancy cannot make it pass.
- The report retains the raw proposal, result, error and Guest counts. In `toolAudit`, `proposed = beforeTask + accepted`, `accepted = platform + beforeGuest + guest` and `accepted = results`. These totals accompany per-call validation. A Guest key proves entry into the simulated provider and cannot prove an external side effect.
- Earlier archives lack these identities. Their original count checks remain strict. Recreate a trace with the new driver to validate individual calls.

Run `npm test -- test/mixed-load` for trace and workload checks. With the disposable PG and Kafka settings above, `npm test -- test/kafka-recovery.test.ts` exercises a lost group acknowledgement, takeover and an ignored old-epoch group. The optional PostgreSQL crash injection also checks replay of that group after losing the asynchronous tail.
