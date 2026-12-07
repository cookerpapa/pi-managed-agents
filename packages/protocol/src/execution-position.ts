/** Position in the one ordered Session log, not another execution lease. */
export type ExecutionLogPosition = Readonly<{
  topic: string;
  partition: number;
  offset: string;
  observation?: Readonly<{
    tenantId: string;
    sessionId: string;
    sourceId: string;
    ordinal: number;
    term: string;
  }>;
}>;

const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const bigintMax = 9223372036854775807n;

export function parseExecutionLogPosition(value: unknown): ExecutionLogPosition {
  const source = value as ExecutionLogPosition | undefined;
  if (
    !source ||
    typeof source.topic !== "string" ||
    !/^[A-Za-z0-9._-]{1,249}$/.test(source.topic) ||
    !Number.isSafeInteger(source.partition) ||
    source.partition < 0 ||
    source.partition > 65535 ||
    typeof source.offset !== "string" ||
    !/^(0|[1-9][0-9]{0,18})$/.test(source.offset) ||
    BigInt(source.offset) > bigintMax ||
    Object.keys(source).length !== (source.observation === undefined ? 3 : 4)
  )
    throw new Error("Invalid execution log position");
  const observer = source.observation;
  if (
    observer !== undefined &&
    (!observer ||
      typeof observer.tenantId !== "string" ||
      !uuid.test(observer.tenantId) ||
      typeof observer.sessionId !== "string" ||
      !uuid.test(observer.sessionId) ||
      typeof observer.sourceId !== "string" ||
      !observer.sourceId ||
      observer.sourceId.length > 512 ||
      !Number.isSafeInteger(observer.ordinal) ||
      observer.ordinal < 0 ||
      observer.ordinal > 2147483647 ||
      typeof observer.term !== "string" ||
      !/^[1-9][0-9]{0,18}$/.test(observer.term) ||
      BigInt(observer.term) > bigintMax ||
      Object.keys(observer).length !== 5)
  )
    throw new Error("Invalid Session observation position");
  return source;
}

export function kafkaProducerLane(sessionId: string, lanes: number): number {
  if (!Number.isSafeInteger(lanes) || lanes < 1) throw new TypeError("Invalid partition count");
  const laneCount = lanes;
  let hash = 2_166_136_261;
  for (let index = 0; index < sessionId.length; index += 1) {
    hash ^= sessionId.charCodeAt(index);
    hash = Math.imul(hash, 16_777_619);
  }
  return (hash >>> 0) % laneCount;
}
