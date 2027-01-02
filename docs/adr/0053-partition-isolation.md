# 53. Keep stalled partitions from blocking unrelated work

PostgreSQL owns each [projection cursor](0001-session-leases-and-directed-wakes.md). The shared Kafka consumer previously stopped fetching for every partition when a single locked partition filled the local queue. With a simulated lock retry, 512 queued records allowed the other partition to progress, while 4,353 stopped all reads.

Keep one consumer, one in-flight batch per partition and the existing global backpressure limits. Only under queue pressure on a multi-partition assignment, isolate a partition with a backlog behind a stalled batch. Pause its fetches and release its uncommitted queued suffix. The in-flight transaction keeps the original batch, order and lock retry rules. Once it succeeds, seek the paused partition to the first position after that committed batch and resume. On reassignment discard the old work and load the PG cursors as usual. Keep the global limit when all work is busy. An uncertain commit still retires the assignment.

Use the existing [Confluent JavaScript 1.10.1 consumer](https://github.com/confluentinc/confluent-kafka-javascript/tree/v1.10.1) and bundled librdkafka. On three disposable brokers a paused reader delivered another partition, and an explicit seek after discarding prefetched messages resumed exactly at the requested offset. Pausing can survive unassignment in this client, so clear any inherited pause when assigning again. The recovery log already retains the unprojected suffix. No extra cursor, broker or process is necessary.

The independent [metering consumer](0019-model-metering.md) also uses this binding. Its timeout applies to each record by default. In a 24-record stream with roughly 50 ms spacing the first batch waited 1.43 seconds. Blocking on the first record and immediately draining available records took 7 ms in the same trial. Keep the 256-record maximum, synchronous PG receipt and subsequent Kafka offset commit.

Install the metering schema once at release with `migrate-metering`. The consumer verifies its own table using a read-only query before joining. Reports remain read-only. The Session database is independent.

Roll either reader independently. Reverting to the previous reader uses the same PG positions or metering group offsets. Exercise a hot locked partition, large records, reassignment, sparse usage and shutdown on the pinned client.
