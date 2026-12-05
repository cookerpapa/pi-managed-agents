// Mounted into the first acceptance Worker only. The event loop and heartbeat
// remain healthy while one Pi input callback never returns.
import { writeFileSync } from "node:fs";
import { WebSocket } from "ws";
import { SegmentMailReader } from "./segment-mail-reader.mjs";
let wedged = false;
const select = SegmentMailReader.prototype.selectAt;
SegmentMailReader.prototype.selectAt = function (scope, at, ...args) {
  if (at === "start" && !wedged) {
    wedged = true;
    writeFileSync("/tmp/wedged-session", scope.sessionId);
    return new Promise(() => {});
  }
  return select.call(this, scope, at, ...args);
};
const emit = WebSocket.prototype.emit;
WebSocket.prototype.emit = function (name, ...args) {
  if (name === "message" && String(args[0]).startsWith("stop:")) {
    writeFileSync("/tmp/missed-stop", "1");
    return true;
  }
  return emit.call(this, name, ...args);
};
await import("../../../packages/supervisor-host/src/independent-session-worker-main.mjs");
