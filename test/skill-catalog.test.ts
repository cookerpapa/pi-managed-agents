import { randomUUID } from "node:crypto";
import { fauxAssistantMessage as answer, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { expect, it } from "vitest";
import { skillExtension } from "../src/skill-tool.ts";
import { context, openHarness, openTarget } from "./fixtures/harness.ts";

it("tries automatic Skill discovery once per lease on failure and accepts an explicit refresh", async () => {
    let reads = 0, beforeRefresh = 0;
    let online = false, prompt = "";
    const extension = skillExtension({
        async catalog() {
            reads++;
            if (!online) throw Error("Catalog unavailable");
            return [{ name: "report", scope: "user", path: "/skills/report/SKILL.md", description: "Make reports" }];
        },
        async submit() { throw Error("Unexpected mutation"); },
    }, { sessionId: randomUUID(), leaseId: randomUUID(), epoch: "1" }, {
        async wait() { throw Error("Unexpected job"); },
    });
    const { root, harness, faux } = await openHarness(await openTarget({ kind: "sqlite", path: ":memory:" }), {
        extensions: [extension],
    });
    try {
        faux.setResponses([
            ...Array.from({ length: 4 }, (_, n) => answer(call("echo", { text: String(n) }), { stopReason: "toolUse" })),
            () => {
                beforeRefresh = reads;
                online = true;
                return answer(call("skill", { action: "refresh" }), { stopReason: "toolUse" });
            },
            ({ messages }) => {
                prompt = JSON.stringify(messages.filter(m => m.role === "system"));
                return answer("Ready");
            },
        ]);
        await (await root.submit({ type: "input", content: "Run the checks" }, context)).wait(context);
        await root.waitForIdle(context);
        expect(beforeRefresh).toBe(1);
        expect(reads).toBe(2);
        expect(prompt).toContain("/skills/report/SKILL.md");
    } finally {
        await harness.close(context);
    }
});
