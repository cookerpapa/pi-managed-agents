import {
  Admin,
  ConfigResourceTypes,
  IncrementalAlterConfigOperationTypes,
} from "@platformatic/kafka";
import { SESSION_LOG_KAFKA_BATCH_BYTES } from "@pi-cloud/protocol";
import { ACCEPTED_FACT_TOPIC } from "@pi-cloud/event-log";

export type ExecutionLogTopicOptions = Readonly<{
  brokers: readonly string[];
  clientId: string;
  topic?: string;
  partitions: number;
  replicas: number;
  manageTopic?: boolean;
  independentSessionLog?: boolean;
  compacted?: boolean;
}>;

function alreadyCreated(error: unknown): boolean {
  if (error instanceof AggregateError)
    return error.errors.length > 0 && error.errors.every(alreadyCreated);
  return (
    typeof error === "object" &&
    error !== null &&
    "apiId" in error &&
    error.apiId === "TOPIC_ALREADY_EXISTS"
  );
}

export class ExecutionLogTopic {
  readonly #admin: Admin;
  readonly #topic: string;
  readonly #partitions: number;
  readonly #replicas: number;
  readonly #manageTopic: boolean;
  readonly #independentSessionLog: boolean;
  readonly #compacted: boolean;
  #started = false;
  constructor(
    options: ExecutionLogTopicOptions,
    private readonly brokerRetentionMs = -1,
  ) {
    if (
      brokerRetentionMs !== -1 &&
      (!Number.isSafeInteger(brokerRetentionMs) || brokerRetentionMs <= 0)
    )
      throw TypeError("Invalid broker retention");
    if (!options.brokers.length || options.brokers.some((s) => !s.trim()))
      throw new TypeError("Kafka brokers are invalid");
    for (const n of [options.partitions, options.replicas])
      if (!Number.isSafeInteger(n) || n < 1) throw new TypeError("Invalid topic sizing");
    this.#compacted = options.compacted === true;
    this.#topic = options.topic ?? ACCEPTED_FACT_TOPIC;
    this.#partitions = options.partitions;
    this.#replicas = options.replicas;
    this.#independentSessionLog = options.independentSessionLog === true;
    this.#manageTopic = options.manageTopic !== false;
    this.#admin = new Admin({
      clientId: `${options.clientId}-log-policy`,
      bootstrapBrokers: [...options.brokers],
      autocreateTopics: false,
    });
  }
  async start(): Promise<void> {
    if (this.#started) throw new Error("Execution log topic can only start once");
    const configs = [
      ...(this.#independentSessionLog
        ? [{ name: "max.message.bytes", value: String(SESSION_LOG_KAFKA_BATCH_BYTES) }]
        : []),
      { name: "cleanup.policy", value: this.#compacted ? "compact" : "delete" },
      ...(this.#compacted
        ? [
            { name: "segment.bytes", value: String(16 * 1024 * 1024) },
            { name: "segment.ms", value: "600000" },
            { name: "max.compaction.lag.ms", value: "86400000" },
          ]
        : []),
      { name: "retention.ms", value: String(this.brokerRetentionMs) },
      { name: "retention.bytes", value: "-1" },
      { name: "message.timestamp.type", value: "LogAppendTime" },
      { name: "min.insync.replicas", value: String(Math.max(1, this.#replicas - 1)) },
    ];
    const topics = this.#manageTopic ? await this.#admin.listTopics() : [this.#topic];
    if (this.#manageTopic && !topics.includes(this.#topic)) {
      try {
        await this.#admin.createTopics({
          topics: [this.#topic],
          partitions: this.#partitions,
          replicas: this.#replicas,
          configs,
        });
      } catch (error) {
        if (!alreadyCreated(error)) throw error;
      }
    }
    const metadata = await this.#admin.metadata({ topics: [this.#topic], forceUpdate: true });
    const topic = metadata.topics.get(this.#topic);
    if (topic?.partitionsCount !== this.#partitions)
      throw new Error("AcceptedFact partition count cannot change within a topic generation");
    if (topic.partitions.some((partition) => partition.replicas.length !== this.#replicas))
      throw new Error("AcceptedFact topic replication does not match configured replicas");
    const described = await this.#admin.describeConfigs({
      resources: [
        {
          resourceType: ConfigResourceTypes.TOPIC,
          resourceName: this.#topic,
          configurationKeys: configs.map(({ name }) => name),
        },
      ],
    });
    const actual = new Map(
      described
        .find((resource) => resource.resourceName === this.#topic)
        ?.configs.map(({ name, value }) => [name, value]),
    );
    for (const config of configs) {
      if (config.name === "max.message.bytes") continue;
      if (actual.get(config.name) !== config.value)
        throw new Error(`AcceptedFact topic ${config.name} must be ${config.value}`);
    }
    if (
      this.#independentSessionLog &&
      !(Number(actual.get("max.message.bytes")) >= SESSION_LOG_KAFKA_BATCH_BYTES)
    ) {
      if (!this.#manageTopic) throw new Error("Session topic max.message.bytes is too small");
      await this.#admin.incrementalAlterConfigs({
        resources: [
          {
            resourceType: ConfigResourceTypes.TOPIC,
            resourceName: this.#topic,
            configs: [
              {
                name: "max.message.bytes",
                configOperation: IncrementalAlterConfigOperationTypes.SET,
                value: String(SESSION_LOG_KAFKA_BATCH_BYTES),
              },
            ],
          },
        ],
      });
    }
    this.#started = true;
  }

  async identity(): Promise<string> {
    if (!this.#started) throw Error("Execution log topic is unavailable");
    const meta = await this.#admin.metadata({ topics: [this.#topic], forceUpdate: true });
    const info = meta.topics.get(this.#topic);
    if (
      !meta.id ||
      !info?.id ||
      /^0+(?:-0+)*$/.test(info.id) ||
      /^A{22}={0,2}$/.test(info.id) ||
      info.partitionsCount !== this.#partitions
    )
      throw Error("Missing Kafka topic identity");
    return JSON.stringify([meta.id, info.id]);
  }

  async partitionOffsets(
    partitions: number[],
    boundary: "earliest" | "latest",
  ): Promise<Record<string, Record<string, string>>> {
    const identity = await this.identity();
    const [topic] = await this.#admin.listOffsets({
      topics: [
        {
          name: this.#topic,
          partitions: partitions.map((partitionIndex) => ({
            partitionIndex,
            timestamp: boundary === "earliest" ? -2n : -1n,
          })),
        },
      ],
    });
    if (topic?.name !== this.#topic || (await this.identity()) !== identity)
      throw Error("Session log changed during retention check");
    const offsets: Record<string, string> = {};
    for (const p of topic.partitions) {
      if (partitions.includes(p.partitionIndex) && p.offset >= 0n)
        offsets[String(p.partitionIndex)] = p.offset.toString();
    }
    if (Object.keys(offsets).length !== partitions.length)
      throw Error("Incomplete Session partition offsets");
    return { [identity]: offsets };
  }

  async checkHealth(): Promise<void> {
    if (!this.#started || !(await this.#admin.listTopics()).includes(this.#topic))
      throw new Error("Execution log topic is unavailable");
  }
  async availablePartitions(): Promise<number[]> {
    if (!this.#started) throw new Error("Execution log topic is unavailable");
    const metadata = await this.#admin.metadata({ topics: [this.#topic], forceUpdate: true });
    const topic = metadata.topics.get(this.#topic);
    if (topic?.partitionsCount !== this.#partitions)
      throw new Error("Execution log partition generation changed");
    return topic.partitions.flatMap((p, index) =>
      p.leader >= 0 &&
      p.replicas.length === this.#replicas &&
      p.isr.length >= Math.max(1, this.#replicas - 1)
        ? [index]
        : [],
    );
  }
  async partitionOwners(groupId: string): Promise<ReadonlyMap<number, string>> {
    // Confluent's native Admin conversion dereferences a null assignor for
    // missing groups. Reuse this existing protocol Admin, including its decoder.
    const groups = await this.#admin.describeGroups({ groups: [groupId] });
    const owners = new Map<number, string>();
    for (const member of groups.get(groupId)?.members.values() ?? [])
      for (const partition of member.assignments?.get(this.#topic)?.partitions ?? [])
        owners.set(partition, member.clientId);
    return owners;
  }
  async close(): Promise<void> {
    this.#started = false;
    await this.#admin.close();
  }
}
