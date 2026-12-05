import { randomUUID } from "node:crypto";
import kafkaNative from "@confluentinc/kafka-javascript";

export async function readRetained(brokers, topic, partition, from, to) {
  const start = BigInt(from),
    end = BigInt(to);
  if (start === end) return [];
  const tap = new kafkaNative.KafkaConsumer(
    {
      "metadata.broker.list": brokers.join(","),
      "group.id": "cursor-check-" + randomUUID(),
      "enable.auto.commit": false,
    },
    {},
  );
  await new Promise((ok, fail) => tap.connect({}, (e) => (e ? fail(e) : ok())));
  try {
    tap.setDefaultConsumeTimeout(200);
    tap.assign([{ topic, partition, offset: Number(start) }]);
    const records = [],
      deadline = Date.now() + 12000;
    while (Date.now() < deadline && (!records.length || BigInt(records.at(-1).offset) < end - 1n)) {
      const batch = await new Promise((ok, fail) =>
        tap.consume(128, (e, rows) => (e ? fail(e) : ok(rows))),
      );
      for (const { offset, value } of batch)
        if (offset >= start && offset < end) records.push({ offset, bytes: value.length, value });
    }
    return records;
  } finally {
    await new Promise((ok) => tap.disconnect(ok));
  }
}
