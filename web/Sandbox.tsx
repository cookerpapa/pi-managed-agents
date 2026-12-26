import { useEffect, useState } from "react";
import { Server } from "lucide-react";
import { api, explain, Refusal } from "./feed.ts";

const phases = {
    stopped: "未运行", reserved: "准备中", starting: "启动中", ready: "运行中",
    unavailable: "连接中断", retiring: "回收中",
};
type Status = {
    allocationId: string | null;
    phase: keyof typeof phases;
    busy: boolean;
    observedAt: string;
    releaseAt: string | null;
    cpuMilli: number | null;
    memoryMib: number | null;
    seconds: number | null;
    usd: string | null;
};

function duration(seconds: number) {
    const minutes = Math.floor(seconds / 60);
    if (!minutes) return "不足 1 分钟";
    const hours = Math.floor(minutes / 60);
    return [hours && hours + " 小时", minutes % 60 && minutes % 60 + " 分钟"].filter(Boolean).join(" ");
}

export function Sandbox({ path }: { path: string }) {
    const [status, set] = useState<Status>();
    const [confirm, ask] = useState<string>();
    const [saving, wait] = useState(false);
    const [error, fail] = useState("");
    const [retry, refresh] = useState(0);
    useEffect(() => {
        if (saving) return;
        const abort = new AbortController();
        let timer: number;
        async function read() {
            try {
                const current = await api<Status>(path + "/sandbox", undefined, abort.signal);
                if (abort.signal.aborted) return;
                set(current);
                if (current.busy || current.phase === "retiring") ask(undefined);
                const changing = ["reserved", "starting", "retiring"].includes(current.phase);
                timer = window.setTimeout(read, changing ? 2000 : 15000);
            } catch (e) {
                if (!abort.signal.aborted) { set(undefined); fail(explain(e)); }
            }
        }
        void read();
        return () => { abort.abort(); clearTimeout(timer); };
    }, [path, saving, retry]);

    async function stop(allocationId: string) {
        wait(true);
        fail("");
        try {
            await api(path + "/stop-sandbox", { allocationId });
            set(undefined);
        } catch (e) {
            fail(e instanceof Refusal && e.code === 409 ? "开发机正在使用或已更换，请核对状态。" : explain(e));
        } finally {
            wait(false);
            ask(undefined);
        }
    }

    const ready = status?.phase === "ready";
    const id = status?.allocationId;
    const remaining = status?.releaseAt
        ? Math.ceil((Date.parse(status.releaseAt) - Date.parse(status.observedAt)) / 60000) : null;
    return (
        <section className="sandbox-status" aria-label="弹性开发机">
            <div className="row">
                <Server /><strong className="fill">弹性开发机</strong>
                <span className={ready ? "online" : ""}>{status ? phases[status.phase] : error ? "状态未知" : "查询中…"}</span>
            </div>
            {status?.phase === "stopped" && <div>下次使用沙箱工具时自动启动。</div>}
            {ready && status && <>
                <div>{status.cpuMilli && status.memoryMib
                    ? status.cpuMilli / 1000 + " vCPU · " + status.memoryMib / 1024 + " GiB" : "规格未知"}
                    {status.seconds !== null && " · 已使用" + duration(status.seconds)}</div>
                <div>{status.usd === null ? "未定价" : "预估 $" + status.usd}
                    {status.busy ? " · 会话使用中，暂不能停止" : remaining !== null &&
                        (remaining > 0 ? " · 约 " + remaining + " 分钟后回收" : " · 等待回收")}</div>
            </>}
            {status?.phase === "unavailable" && <div>正在核实实例状态，暂时停止计量。</div>}
            {status?.phase === "retiring" && <div>计量已结束，正在释放计算资源。</div>}
            {id && !status.busy && (ready || status.phase === "unavailable") && (
                confirm === id ? <>
                    <div className="workspace-warning">停止后，所有会话共享的进程和临时文件将丢失。/workspace 文件会保留。</div>
                    <div className="row">
                        <button type="button" disabled={saving} onClick={() => ask(undefined)}>取消</button>
                        <button type="button" className="primary danger" disabled={saving} onClick={() => void stop(id)}>确认停止开发机</button>
                    </div>
                </> : <div className="row">
                    <span className="fill">{ready && "保活期间计入用量"}</span>
                    <button type="button" className="delete-workspace" onClick={() => { fail(""); ask(id); }}>停止开发机</button>
                </div>
            )}
            {error && <div role="alert" className="workspace-warning">{error} <button type="button"
                onClick={() => { fail(""); refresh(n => n + 1); }}>刷新</button></div>}
        </section>
    );
}
