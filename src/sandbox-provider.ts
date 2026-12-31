import { createHash, randomUUID } from "node:crypto";
import { unlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import type { Volume } from "./workspace-storage.ts";
import type { ImageContent } from "@earendil-works/pi-ai";
import { DEFAULT_IMAGE_LIMITS } from "@earendil-works/pi-durable/tools";
import { readImage } from "./read-image.ts";
import type { ToolCommand } from "./tool-executor.ts";

export type Instance = { allocation: string; instance: string };
export type Capacity = { cpuMilli: number; memoryMib: number };
export function capacity(cpuMilli: number, memoryMib: number): Capacity | "running" {
    if (![cpuMilli, memoryMib].every(x => Number.isInteger(x) && x > 0 && x <= 2147483647)) return "running";
    return { cpuMilli, memoryMib };
}
export type Result = { text: string; isError: boolean; image?: ImageContent; cwdUnavailable?: true };
export type GuestRequest = { cwd: string; command: ToolCommand; deadline: number; timeoutMs: number };
export type MountCheck = { name: string; skills: boolean };
export type MountProof = { workspace: string; skills: string | null };
export type SandboxProvider = {
    application?(target: Instance, port: number, signal: AbortSignal): Promise<import("node:stream").Duplex>;
    create(allocation: string, volume: Volume): Promise<string>;
    find(allocation: string): Promise<string | undefined>;
    inspect(target: Instance): Promise<Capacity | "running" | "stopped" | "unknown">;
    checkMount(target: Instance, check: MountCheck): Promise<MountProof>;
    execute(target: Instance, request: GuestRequest): Promise<unknown>;
    destroy(target: Instance, receipt?: "retain"): Promise<void>;
    verifyDeletion?(target: Instance): Promise<void>;
    forgetReceipt?(target: Instance): Promise<void>;
    close(): Promise<void>;
};

export function label(allocation: string) {
    return "pma-" + allocation;
}
export function sessionLabel(id: string) {
    return createHash("sha256").update(id).digest("hex").slice(0, 12);
}
// Probe an unpredictable file created exclusively by the storage owner. Never adopt by name alone.
export async function verifyMount(provider: SandboxProvider, target: Instance, volume: Volume) {
    const name = ".pma-check-" + randomUUID();
    const workspace = randomUUID();
    const skills = volume.skills ? randomUUID() : null;
    const files: string[] = [];
    async function mark(dir: string, value: string) {
        const path = join(dir, name);
        await writeFile(path, value, { flag: "wx", mode: 0o644 });
        files.push(path);
    }
    try {
        await mark(volume.path, workspace);
        if (volume.skills && skills) await mark(volume.skills, skills);
        const proof = await provider.checkMount(target, { name, skills: skills !== null });
        if (proof.workspace !== workspace || proof.skills !== skills) throw Error("Mount identity not confirmed");
    } finally {
        await Promise.all(files.map(path => unlink(path)));
    }
}

export async function runGuest(
    provider: SandboxProvider,
    target: Instance,
    cwd: string,
    command: ToolCommand,
    deadline: number,
): Promise<Result> {
    const remaining = deadline - Date.now() - 500;
    if (remaining <= 500) return { text: "Deadline expired before dispatch.", isError: true };
    const timeoutMs = Math.min(remaining - 300, Number(command.arguments.timeout ?? 120) * 1000);
    const imageRead = command.name === "read";
    if (imageRead && !command.imageLimits) command = { ...command, imageLimits: DEFAULT_IMAGE_LIMITS };
    const result = await provider.execute(target, { cwd, command, timeoutMs, deadline: deadline - 500 }) as Partial<Result> | null;
    if (
        typeof result?.text !== "string" ||
        typeof result.isError !== "boolean" ||
        Buffer.byteLength(result.text) > 34000
    )
        throw Error("Invalid tool reply");
    const image = imageRead && !result.isError && readImage(result.image, command.imageLimits?.maxBytes);
    if (result.image !== undefined && !image)
        return { text: "Invalid or oversized image reply.", isError: true };
    return {
        ...(image && { image }),
        text: result.text,
        isError: result.isError,
        ...(result.isError && result.cwdUnavailable === true && { cwdUnavailable: true as const }),
    };
}
