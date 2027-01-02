import { randomUUID } from "node:crypto";
import { expect, it } from "vitest";
import { Value } from "typebox/value";
import { resolveAction, selected, EnvironmentDoc, selectParameters, type Selection } from "../src/environment-selection.ts";
import { context,openHarness,openTarget } from "./fixtures/harness.ts";
import { fauxAssistantMessage as answer } from "@earendil-works/pi-ai/providers/faux";

const id = randomUUID();
const choice:Selection={turnId:randomUUID(),ids:[id],devices:[{deviceId:id,connectionId:randomUUID(),revision:randomUUID()}]};
it("keeps target identity separate from paths and refuses incompatible options",()=>{
    expect(Value.Check(selectParameters,{ids:[id,id]})).toBe(false);
    expect(Value.Check(selectParameters,{ids:[]})).toBe(true);
    expect(resolveAction("read",{path:"/device/app"},choice)).toMatchObject({kind:"device",name:"device_read",input:{deviceId:id,path:"app"}});
    expect(resolveAction("bash",{command:"ls"},choice)).toMatchObject({name:"device_exec",input:{access:"read"}});
    expect(()=>resolveAction("read",{path:"x",offset:1},choice)).toThrow("pagination");
    expect(()=>resolveAction("bash",{command:"x",timeout:1},choice)).toThrow("timeout");
    expect(()=>resolveAction("read",{path:"x",environment_id:"cloud"},choice)).toThrow("not selected");
    const multi={...choice,ids:["cloud",id]};
    expect(()=>resolveAction("bash",{command:"x"},multi)).toThrow("Multiple");
    expect(()=>resolveAction("bash",{environment_id:"cloud",command:"x",access:"read"},multi)).toThrow("read-only");
    expect(resolveAction("read",{path:"x",offset:2,environment_id:"cloud"},multi)).toEqual({kind:"cloud",name:"read",args:{path:"x",offset:2}});
    expect(()=>resolveAction("write",{path:"x",content:"x"},{...choice,ids:[],devices:[]})).toThrow("Select");
});

it("retains the Turn selection across native compaction without copying it into a fork or a later Turn",async()=>{
    const {harness,root,faux}=await openHarness(await openTarget({kind:"sqlite",path:":memory:"}));
    try{
        await root.commit(async tx=>{Object.assign(await tx.doc(EnvironmentDoc,root.id),choice);},context);
        faux.setResponses([answer("One"),answer("Two"),answer("Summary")]);
        for(const word of ["old","recent"]){
            const input=await root.submit({type:"input",content:(word+" ").repeat(220)},context);
            await input.wait(context);
        }
        const last=(await root.entries({},1,undefined,context)).items[0];
        const fork=await root.fork(last.id,{ownership:{kind:"ownerless"}},context);
        expect(await harness.snapshot(EnvironmentDoc,fork.id,context)).toBeUndefined();
        const task=await root.compact("Summarize",context);
        expect((await harness.waitForTask(task,context)).state.outcome?.status).toBe("completed");
        await root.waitForIdle(context);
        expect((await root.context(context)).head?.kind).toBe("pi.compaction");
        expect(await selected(harness,choice.turnId,context)).toEqual(choice);
        expect((await selected(harness,randomUUID(),context)).ids).toEqual(["cloud"]);
    }finally{await harness.close(context);}
});
