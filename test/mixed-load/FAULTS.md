# Mixed-load failure experiments

Use the [isolated benchmark setup](README.md#run-on-an-isolated-host) with a disposable PostgreSQL instance, three local Kafka brokers and a new output directory per trial. The model and Guest simulator use generated inputs. The scheduler, Worker leases, Kafka consumer group, projections and recovery paths run normally.

```sh
node test/mixed-load/run.mjs --sessions 16 --workers 2 --slots 10 --projectors 2 \
    --ramp 1 --warmup 3 --profile inspect --pace 0.4 --seconds 58 \
    --fault worker --fault-at 8 --out /tmp/pma-worker-loss &&
node test/mixed-load/faults.mjs /tmp/pma-worker-loss
```

The driver injects one fault at the given second of the measured window, by default one third of the way through. Keep at least 45 seconds after Worker loss and 12 seconds after other faults. Increase those windows under load. Run each mode separately with the same seed and compare with an ordinary run without either fault flag.

| Mode | Injection | Affected group |
|---|---|---|
| `worker` | Kill the Worker with the most verified active leases and immediately launch a replacement. Requires at least two Workers. | Sessions whose running leases still match the victim just after its exit. |
| `partition` | Lock the projection cursor with the largest nonzero offset for five seconds. | Sessions publishing to the locked partition. |
| `projector` | Gracefully stop one Projector and launch a new consumer. Requires at least two Projectors. | Partitions last observed on the departing reader before injection. |
| `partition-rebalance` | Acquire the same lock and replace the Projector observed applying that partition. Requires at least two Projectors. | Only the locked partition. The other group can also experience rebalancing. |

Injection checks the generated topic against the current database, uses only the driver's own benchmark child processes and accepts no PID arguments. The cursor lock has its own transaction and server-side timeout. Worker loss uses SIGKILL, so the benchmark cannot rely on the last Worker trace row reaching disk. Projector replacement measures voluntary group departure. It does not simulate a missing broker or the consumer heartbeat timeout.

## Reading the report

Both commands must succeed. The second command produces `fault-report.json`. A normal run continues to use `report.mjs`. The fault report checks the following evidence.

- Every measured execution maps to a model tool proposal. No proposal key started twice at the simulated Guest or device, including during drain. Check `executions.affectedInFlight` before drawing conclusions about tools already running at injection. Two independent model calls can have the same logical effect and distinct keys.
- Successful projection batches cover each partition from offset zero without gaps or overlaps. This check assumes the benchmark's fresh topic and nontransactional producers. All traced Worker acknowledgements fit in the covered prefixes. The projector can see additional records from the fence publisher or a killed Worker's unflushed trace. Only an incomplete final row from that Worker can be discarded.
- The final observation has no backlog or outstanding work. All roots have settlement records. An epoch change is permitted only for the verified victim group.
- `worker.sameTurnMs` measures time from the kill request to a different Worker claiming the same Turn in epoch 2. A racing final projection can settle a Turn in epoch 1. At least one actual takeover is required. `afterLeaseMs` subtracts the approximate remaining lease duration sampled in PostgreSQL just after exit.
- `rebalance.firstCommitMs` measures the first successful projection by a new owner for each observed transfer from the departing Projector. This includes time waiting for traffic. The replacement itself must commit a batch before drain. The combined trial must also prove transfer of the locked partition.
- `lock.peakLag` samples the locked partition roughly once per second. `nextCommitMs` measures time to the first observed commit there after rollback. A run without observed backlog or resumed projection fails.

`before`, `during` and `after` separate the fault interval from its surroundings. The interval ends after 32 seconds for Worker recovery, 10 seconds for a Projector replacement, or at lock release for either lock trial. The intervals exclude warmup and accelerated drain. They are fixed observation windows, independent of observed recovery times.

`startMs` measures model response completion to simulated Guest start for calls that actually started in the window. Read it with the sample count and takeover times. A Session doing nothing while waiting for a lease produces no latency samples. A missing quantile means zero observations. Worker groups can share Kafka partitions, so only aggregate backlog is reported for that mode. Partition modes also show projected records and backlog per group. Lag is sampled across two systems and can include records produced between reads.
