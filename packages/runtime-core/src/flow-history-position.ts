import { Buffer } from "node:buffer";
export type FlowHistoryPosition = {
  version: 3;
  session: string;
  window: string;
  source: string;
} & (
  | { kind: "message"; seq: string; ordinal: number }
  | { kind: "interrupted"; topic: string; partition: number; offset: string }
);
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const bigint = (v: unknown) =>
  typeof v === "string" && /^(0|[1-9][0-9]{0,18})$/.test(v) && BigInt(v) <= 9223372036854775807n;
export function encodeFlowPosition(position: FlowHistoryPosition): string {
  // The same row can be found through a schedule, a Fork or a history page.
  // PostgreSQL JSONB does not preserve the JS property insertion order.
  const { version, session, window, source, kind } = position;
  const point =
    kind === "message"
      ? { seq: position.seq, ordinal: position.ordinal }
      : { topic: position.topic, partition: position.partition, offset: position.offset };
  return Buffer.from(JSON.stringify({ version, session, window, source, kind, ...point })).toString(
    "base64url",
  );
}
export function decodeFlowPosition(token: string, session: string): FlowHistoryPosition {
  if (!/^[A-Za-z0-9_-]{1,2048}$/.test(token)) throw Error("Invalid message position");
  const p = JSON.parse(Buffer.from(token, "base64url").toString("utf8"));
  if (
    !p ||
    p.version !== 3 ||
    p.session !== session ||
    !uuid.test(p.session) ||
    typeof p.window !== "string" ||
    !uuid.test(p.window) ||
    typeof p.source !== "string" ||
    !uuid.test(p.source) ||
    !(
      (p.kind === "message" &&
        bigint(p.seq) &&
        Number.isSafeInteger(p.ordinal) &&
        p.ordinal >= 0 &&
        p.ordinal < 2147483647) ||
      (p.kind === "interrupted" &&
        typeof p.topic === "string" &&
        /^[A-Za-z0-9._-]{1,249}$/.test(p.topic) &&
        Number.isSafeInteger(p.partition) &&
        p.partition >= 0 &&
        p.partition <= 2147483647 &&
        bigint(p.offset))
    )
  )
    throw Error("Invalid message position");
  return p;
}
