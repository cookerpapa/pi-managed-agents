import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { expect, it } from "vitest";
import { WebSocket } from "ws";
import { devices } from "../src/device-control.ts";
import { startDeviceGateway } from "../src/device-gateway.ts";
import { deviceTools } from "../src/device-tools.ts";
import { openLab } from "./device-link/lab.ts";
import { setup } from "./device-link/fixture.ts";

const base = process.env.PMA_TEST_DATABASE_URL, guest = process.env.PMA_TEST_DEVICE_GUEST;
const poll = {timeout:15000};
const tool = {stopReason:"toolUse" as const};
const select=(id:string)=>msg(call("select_environments",{ids:[id]}),tool);

it.skipIf(!base || !guest)("keeps an enrolled Linux export across a gateway restart and admits the exact reviewed write after Worker handoff",async()=>{
    const clean=new AsyncDisposableStack();
    try {
        const env=await setup(clean);
        const {lab,dir,client,enable,id,action,list,state,connection}=env;
        const peer=await connection();
        await env.replay();
        expect(await connection()).toBe(peer);
        await env.restart();
        await expect.poll(async()=>(await list()).devices[0]?.status,poll).toBe("online");
        expect(await connection()).not.toBe(peer);
        await lab.send("Use the explicitly granted report", undefined, true);
        await enable("ask");
        const first=client();
        const request={path:"report.txt",content:"changed once"};
        first.faux.setResponses([select(id),msg(call("write",request),tool)]);
        const pending=async()=>(await list(true)).approvals[0];
        await expect.poll(pending,poll).toMatchObject({action:"write",deviceId:id});
        expect(JSON.parse((await pending()).summary)).toEqual({path:"report.txt",content:"changed once"});
        expect(await readFile(join(dir,"report.txt"),"utf8")).toBe("test-state");
        await expect.poll(()=>first.worker.reclaimableSlots,poll).toBe(1);
        expect(await first.worker.stop(3000)).toBe(true);
        await expect.poll(state,poll).toBe("sleeping");
        const approve={id:(await pending()).id,action:"decide",allow:true};
        await action(approve);
        await expect(action(approve)).rejects.toMatchObject({status:409});
        await expect.poll(state,poll).toBe("queued");
        const second=client();
        let result="";
        second.faux.setResponses([
            msg(call("read",{path:"report.txt"}),tool),
            ({messages})=>{result=JSON.stringify(messages.filter(m=>m.role==="toolResult"));return msg("done");},
        ]);
        await expect.poll(state,poll).toBe("completed");
        expect(result).toContain("changed once");
        expect(await readFile(join(dir,"report.txt"),"utf8")).toBe("changed once");
        expect((await lab.pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        await action({action:"remove",id});
        expect((await env.exit)[0]).toBe(0);
        expect(lab.errors).toEqual([]);
    } finally {await clean.disposeAsync();}
},70000);

it.skipIf(!base || !guest)("checks rule, read, full and revocation on a live Worker without changing its project",async()=>{
    const clean=new AsyncDisposableStack();
    try {
        const {lab,dir,client,enable,id,list,state}=await setup(clean);
        await lab.send("Exercise policy changes", undefined, true);
        await enable("full");
        const {faux}=client();
        let results:boolean[]=[];
        const write=()=>msg(call("write",{path:"report.txt",content:"first"}),tool);
        faux.setResponses([
            select(id),write(),
            async()=>{await enable("read");return select(id);},
            write(),
            async()=>{
                await enable("auto");return select(id);
            },
            ()=>{
                return msg(call("edit",{path:"report.txt",oldText:"first",newText:"second"}),tool);
            },
            write(),
            ({messages})=>{results=messages.filter(m=>m.role==="toolResult").filter(m=>m.toolName!=="select_environments").map(m=>m.isError);return msg("done");},
        ]);
        await expect.poll(async()=>(await list(true)).approvals.length,poll).toBe(1);
        await enable("read");
        await expect.poll(state,poll).toBe("completed");
        expect(results).toEqual([false,true,false,true]);
        expect(await readFile(join(dir,"report.txt"),"utf8")).toBe("second");
        expect(lab.errors).toEqual([]);
    } finally {await clean.disposeAsync();}
},45000);

it.skipIf(!base)("rejects stale pairing, approval and disconnect when an enrolled device moves to a second gateway",async()=>{
    const clean=new AsyncDisposableStack();
    try {
        const lab=await openLab(base!);
        clean.defer(lab.close);
        const {pool,grant,errors}=lab;
        const secret=randomUUID();
        const routes:Record<string,string>={};
        const network={routes,secret};
        const key=randomBytes(32).toString("base64url");
        for(const gateway of ["old","new"]){
            const host=await startDeviceGateway({pool,gateway,secret,onError:e=>errors.push(e)});
            routes[gateway]="http://127.0.0.1:"+host.port;
            clean.defer(host.close);
        }
        const control=(params:Record<string,unknown>)=>devices(pool,network,grant,params);
        const pair=await control({action:"pair",name:"Linux"});
        if (!("token" in pair)) throw Error("Expected ticket");
        const dial=(gateway:string,token?:string,identity=key)=>{
            const client=new WebSocket(routes[gateway].replace("http:","ws:")+"/v1/device-link/"+pair.id,
                {headers:{Authorization:"Bearer "+identity,"X-PMA-Writable":"true",...(token?{"X-PMA-Pairing":token}:{})}});
            clean.defer(()=>client.terminate());
            return client;
        };
        const first=dial("old",pair.token);
        const firstId=JSON.parse((await once(first,"message"))[0].toString()).connectionId;
        await expect(once(dial("new",pair.token),"open")).rejects.toThrow("401");
        await expect(once(dial("new",undefined,randomBytes(32).toString("base64url")),"open")).rejects.toThrow("401");
        await lab.send("Write a file", undefined, true);
        const list=async()=>{
            const data=await control({action:"list",sessionId:grant.sessionId});
            if (!("devices" in data)) throw Error("Missing catalog");
            return data;
        };
        await control({action:"grant",id:pair.id,sessionId:grant.sessionId,workspaceId:grant.workspaceId,
            crossWorkspace:false,revision:null,mode:"ask"});
        const {worker,faux}=lab.worker((jobs,claim)=>[deviceTools(pool,network,jobs,claim,lab.transport)]);
        const received:string[]=[];
        first.on("message",()=>received.push("old"));
        let results:boolean[]=[];
        faux.setResponses([
            select(pair.id),
            msg(call("write",{path:"old.txt",content:"never issue"}),tool),
            select(pair.id),
            msg(call("read",{path:"fresh.txt"}),tool),
            ({messages})=>{results=messages.filter(m=>m.role==="toolResult").filter(m=>m.toolName!=="select_environments").map(m=>m.isError);return msg("done");},
        ]);
        await expect.poll(()=>worker.reclaimableSlots,poll).toBe(1);
        const question=(await list()).approvals[0];
        expect(question.action).toBe("write");
        const closed=once(first,"close");
        const second=dial("new");
        second.on("message",data=>{
            const m=JSON.parse(data.toString());
            if(m.type!=="run") return;
            received.push(m.action);
            second.send(JSON.stringify({id:m.id,text:"ok",isError:false}));
        });
        const secondId=JSON.parse((await once(second,"message"))[0].toString()).connectionId;
        expect(secondId).not.toBe(firstId);
        expect((await closed)[0]).toBe(4001);
        await expect(control({action:"decide",id:question.id,allow:true})).rejects.toThrow();
        await expect.poll(async()=>(await pool.query("SELECT state FROM pma_platform.turns")).rows[0].state,poll)
            .toBe("completed");
        expect(results).toEqual([true,false]);
        expect(received).toEqual(["read"]);
        expect((await list()).devices[0].status).toBe("online");
        expect((await pool.query("SELECT gateway_id,connection_id FROM pma_platform.devices")).rows)
            .toEqual([{gateway_id:"new",connection_id:secondId}]);
        expect(errors).toEqual([]);
    } finally {await clean.disposeAsync();}
}, 45000);

it.skipIf(!base || !guest)("cannot route a device write to cloud when the successor lacks gateway settings",async()=>{
    const clean=new AsyncDisposableStack();
    try {
        const {lab,id,dir,client,enable,state,list,action}=await setup(clean);
        await lab.send("Change my device file",undefined,true);
        await enable("ask");
        const first=client();
        first.faux.setResponses([
            select(id),
            msg(call("write",{path:"report.txt",content:"new content"}),tool),
        ]);
        await expect.poll(async()=>(await list(true)).approvals[0],poll).toMatchObject({action:"write"});
        const question=(await list(true)).approvals[0];
        await expect.poll(()=>first.worker.reclaimableSlots,poll).toBe(1);
        expect(await first.worker.stop(3000)).toBe(true);
        await expect.poll(state,poll).toBe("sleeping");
        await action({action:"decide",id:question.id,allow:true});
        await expect.poll(state,poll).toBe("queued");
        let contacted=0;
        const forbidden=async():Promise<never>=>{contacted++;throw Error("Unexpected cloud dispatch");};
        const next=lab.worker((jobs,lease)=>[deviceTools(lab.pool,undefined,jobs,lease,{prepare:forbidden,execute:forbidden})]);
        let replies:boolean[]=[];
        next.faux.setResponses([
            msg(call("write",{path:"report.txt",content:"second attempt"}),tool),
            ({messages})=>{
                replies=messages.filter(m=>m.role==="toolResult").filter(m=>m.toolName==="write").map(m=>m.isError);
                return msg("Unavailable");
            },
        ]);
        await expect.poll(state,poll).toBe("completed");
        expect(replies).toEqual([true,true]);
        expect(contacted).toBe(0);
        expect(await readFile(join(dir,"report.txt"),"utf8")).toBe("test-state");
        expect(lab.errors).toEqual([]);
    } finally {await clean.disposeAsync();}
},60000);
