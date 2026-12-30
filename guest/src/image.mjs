// The helper runs in the Guest. Its stdin is the file already opened by Rust.
import { readSync } from "node:fs";
import { detectSupportedImageMimeType, imageDimensions } from "/opt/pma/node_modules/@earendil-works/pi-durable/dist/tools/image.js";
import { createNodePiImages } from "/opt/pma/node_modules/@earendil-works/pi-durable/dist/images/pi-images/node.js";

async function readImage() {
    const size = Number(process.argv[1]);
    const limits = JSON.parse(process.argv[2]);
    if (!(size > 0 && size <= 32 * 1024 * 1024)) throw Error();
    const input = Buffer.alloc(size + 1);
    let n = 0;
    while (n <= size) {
        const got = readSync(0, input, n, size + 1 - n, null);
        if (!got) break;
        n += got;
    }
    if (n !== size) throw Error();
    const bytes = input.subarray(0, n);
    const type = detectSupportedImageMimeType(bytes);
    if (!type) throw Error();
    const dimensions = imageDimensions(bytes, type);
    if (dimensions && dimensions.width * dimensions.height > 64_000_000)
        return { isError: true, text: "Image exceeds 64 megapixels" };
    const processor = await createNodePiImages({ worker: false });
    const prepared = await processor.prepare(bytes, type, limits);
    if (!prepared || prepared.data.length > limits.maxBytes) throw Error();
    const { data, mimeType, resized } = prepared;
    let text = "Read image file [" + mimeType + "].";
    if (resized) text += " Resized from " + resized.originalWidth + "x" + resized.originalHeight
        + " to " + resized.width + "x" + resized.height + ".";
    return { text, isError: false, image: { type: "image", mimeType, data } };
}

const result = await readImage().catch(() => ({ isError: true, text: "Unable to decode image within model limits" }));
process.stdout.write(JSON.stringify(result));
