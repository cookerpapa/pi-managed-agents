import { randomBytes } from "node:crypto";
import { crc32, deflateSync } from "node:zlib";

export function fixturePng(side = 512) {
  const chunk = (name, data) => {
    const body = Buffer.concat([Buffer.from(name), data]),
      length = Buffer.alloc(4),
      sum = Buffer.alloc(4);
    length.writeUInt32BE(data.length);
    sum.writeUInt32BE(crc32(body));
    return Buffer.concat([length, body, sum]);
  };
  const stride = 1 + side * 3,
    pixels = randomBytes(side * stride);
  for (let row = 0; row < side; row++) pixels[row * stride] = 0;
  const header = Buffer.alloc(13);
  header.writeUInt32BE(side);
  header.writeUInt32BE(side, 4);
  header[8] = 8;
  header[9] = 2;
  return Buffer.concat([
    Buffer.from("89504e470d0a1a0a", "hex"),
    chunk("IHDR", header),
    chunk("IDAT", deflateSync(pixels, { level: 0 })),
    chunk("IEND", Buffer.alloc(0)),
  ]).toString("base64");
}
