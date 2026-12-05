import { Buffer } from "node:buffer";

// Native entries carry the ordinal assigned inside their source commit. The seal
// and its optional interrupted text share an offset; only the text is addressable.
export const interruptedHistorySlot = 2147483647;
export type FlowHistoryPosition = {
  version: 4;
  session: string;
  window: string;
  source: string;
  topic: string;
  partition: number;
  offset: string;
  slot: number;
};
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
export function encodeFlowPosition(position: FlowHistoryPosition): string {
  const { version, session, window, source, topic, partition, offset, slot } = position;
  return Buffer.from(
    JSON.stringify({ version, session, window, source, topic, partition, offset, slot }),
  ).toString("base64url");
}
export function decodeFlowPosition(token: string, session: string): FlowHistoryPosition {
  if (!/^[A-Za-z0-9_-]{1,2048}$/.test(token)) throw Error("Invalid message position");
  const p = JSON.parse(Buffer.from(token, "base64url").toString("utf8"));
  if (
    !p ||
    p.version !== 4 ||
    p.session !== session ||
    typeof p.session !== "string" ||
    !uuid.test(p.session) ||
    typeof p.window !== "string" ||
    !uuid.test(p.window) ||
    typeof p.source !== "string" ||
    !uuid.test(p.source) ||
    typeof p.topic !== "string" ||
    !/^[A-Za-z0-9._-]{1,249}$/.test(p.topic) ||
    !Number.isSafeInteger(p.partition) ||
    p.partition < 0 ||
    p.partition > 2147483647 ||
    typeof p.offset !== "string" ||
    !/^(0|[1-9][0-9]{0,18})$/.test(p.offset) ||
    BigInt(p.offset) > 9223372036854775807n ||
    !Number.isSafeInteger(p.slot) ||
    p.slot < 0 ||
    p.slot > interruptedHistorySlot
  )
    throw Error("Invalid message position");
  return p;
}
