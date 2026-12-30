# Collection on the local Debian deployment

The [resource manager](sandboxes.md#lifecycle-and-failures) already expires completed Turns' sandbox uses. It owns VM destruction. These two independent jobs handle storage. Run one pair per deployment. Neither job needs a live Harness or sends a user message.

| Command | What it can reclaim |
|---|---|
| `node src/main.ts retention` | Only the projected Session log prefix older than seven days by Kafka record timestamp. A lagging partition keeps its unprojected tail. |
| `node src/main.ts history-gc` | Unreferenced history from completed edits on the next eligible pass, subject to the [idle and reference checks](agents.md#postgresql-history-collection). Edit receipts expire separately after seven days. |

Both commands default to a dry run. The scheduled services pass `--apply`. Before enabling them, verify the PG primary, Kafka cluster and Session topic together. Keep automatic time and size expiry disabled on the topic. Use `message.timestamp.type=LogAppendTime` to date new records on the broker. With `CreateTime` a producer clock can change the age calculation. Changing this setting does not rewrite previous records. Keep clocks synchronized.

The [systemd units](../deploy/systemd) use the local deployment's existing `/opt/pma-local/bin/run-role` launcher. It must run the current image once with the role and remaining arguments, passing only the role's existing settings. Other installations can schedule the Node commands directly. In direct PostgreSQL mode use only the history job.

## Inspect and enable

```sh
sudo /opt/pma-local/bin/run-role retention
sudo /opt/pma-local/bin/run-role history-gc
sudo install -m 0644 deploy/systemd/pma-gc@.service deploy/systemd/pma-gc@.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now pma-gc@retention.timer pma-gc@history-gc.timer
systemctl list-timers 'pma-gc@*'
```

The timers use the top of each hour plus up to five minutes of jitter. A missed calendar event can activate the next time the timer starts. The same service never overlaps itself. Check the journal after a failure. Each run recomputes eligibility, so retry at the next firing. Alert on repeated failures, disk pressure, slow projection or an increasing number of due history sources.

```sh
journalctl -u pma-gc@retention.service -u pma-gc@history-gc.service -n 40
```

For each tracked partition the candidate range starts at `earliest` and stops just before `keepFrom`. With the seven-day cutoff at 150 and PG `next_offset` at 120, deletion ends at 119. No cursor means no deletion. Record offsets describe the logical boundary. Disk space can be released later when whole segments are eligible.

The history preview counts distinct released sources before idle checks in `plan.sources` and requests at least seven days old in `plan.requests`. A run can remove history with zero expired requests or remove receipts with zero sources. The `receipts` count includes member rows. Outstanding sources delay expiry of the whole request. The first run after [upgrading the collector](adr/0018-history-collection-and-receipts.md) can reclaim unreferenced history released less than seven days ago.

The job starts each run at a randomly selected eligible source. It takes at most one batch from each before wrapping around in UUID order. Each transaction rechecks eligibility, skips locked sources and deletes up to 512 history rows from one source. A waiting writer on the same Session can proceed at commit. When a source is drained, the collector checks the gaps between visible ranges before merging. Fork references still prevent deletion.

`PMA_GC_BATCHES` defaults to 100. The report gives the number of productive transactions in `batches`. A true `budgetUsed` means the full allowance was used. It does not prove a backlog remains. The cursor lives only for this invocation. After an interruption a new job reads the outstanding releases from PostgreSQL. A dry run reports zero batches.

The [batch size comparison](performance/history-gc-batches.md) measures how the 512-row limit affects same-Session input latency, whole-Session removal and final range checks.

## Pause or roll back

```sh
sudo systemctl disable --now pma-gc@retention.timer pma-gc@history-gc.timer
systemctl is-active pma-gc@retention.service pma-gc@history-gc.service
```

Wait for both services to be inactive before changing the image or restoring a backup. Earlier retention images can delete the entire projected prefix. Never run them on this schedule. Deleted offsets cannot be restored by stopping a timer. Keep backups with the matching Kafka suffix. See [recovery constraints](runtime.md#session-log-retention).
