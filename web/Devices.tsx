import { useEffect, useRef, useState } from "react";
import { Copy, Eye, EyeOff, Laptop, MonitorSmartphone, Plus, RefreshCw, Trash2 } from "lucide-react";
import { Dialog } from "./Chat.tsx";
import { api, explain, Refusal } from "./feed.ts";
import type { Session } from "./model.ts";
import type { SessionTree } from "./agents.ts";
import "./devices.css";

const access = {
    read: ["只读", "允许读取共享目录内的文件。"],
    ask: ["逐次询问", "允许读取。写入和编辑文件前需要你批准。"],
    auto: ["自动审批", "允许读取和按原文精确编辑。写入整个文件仍需你批准。"],
    full: ["完全访问", "在设备开放的范围内允许读写，不逐次询问。"],
};
type Mode = keyof typeof access;
const developmentAccess = {
    read: "可执行只读命令，包括读取项目隐藏文件。禁止传输和修改项目。",
    ask: "每条开发命令、文件传输和修改都需要你确认。",
    auto: "当前自动批准设备范围内的所有操作，效果与完全访问相同。",
    full: "允许在本地授权范围内执行命令和双向复制文件，不再逐次确认。",
};
const toolAccess = {
    read: "只读模式不允许调用此设备的工具。",
    ask: "每次调用都要先由你核对工具名和参数并批准。",
    auto: "当前自动批准所有已登记的工具调用，效果与完全访问相同。",
    full: "允许调用配对时登记的全部工具，无需逐次确认。",
};
const actions: Record<string,string> = {
    write: "写入文件", edit: "编辑文件", exec: "执行命令（项目只读）", exec_write: "执行命令（项目可写）",
    upload:"复制到云工作区", download:"复制到本机", copy:"设备间复制文件", invoke:"调用设备工具",
};
const states = { pairing: "待配对", offline: "离线", online: "在线" };
const hostLabel = "本机 MCP · 当前用户权限";
const hostNotice = <small className="device-host">本机 MCP 以当前用户权限运行，可访问本机文件、网络和设备。只启动你信任的服务。</small>;
type Device = {
    id: string;
    name: string;
    status: keyof typeof states;
    writable: boolean;
    development: boolean;
    hostMcp: boolean;
    actions: { name: string; description: string }[];
    mode: Mode | null;
    crossWorkspace: boolean;
    revision: string | null;
    grantedWorkspaceName?: string | null;
};
type Request = { id: string; deviceId: string; sessionId: string; hostMcp: boolean; action: string; summary: string; expiresAt: string };
type Catalog = {
    devices: Device[];
    approvals: Request[];
    rootSessionId: string | null;
    workspaceId: string | null;
    workspaceName: string | null;
    personal: boolean;
    environmentSelection: boolean;
};
type Invitation = { id: string; token: string; expiresAt: string };

function CopyField({ value, secret = false }: { value: string; secret?: boolean }) {
    const [visible, reveal] = useState(!secret);
    const [copied, result] = useState("");
    const label = secret ? "配对码" : "命令";
    return (
        <div className="device-field">
            <code>{visible ? value : "•••• •••• ••••"}</code>
            {secret && <button title={(visible ? "隐藏" : "显示") + label} onClick={() => reveal(!visible)}>
                {visible ? <EyeOff /> : <Eye />}
            </button>}
            <button aria-label={"复制" + label} title={"复制" + label} onClick={async () => {
                try {
                    await navigator.clipboard.writeText(value);
                    result("已复制");
                } catch {
                    reveal(true);
                    result("请手动复制");
                }
            }}><Copy /></button>
            {copied && <small role="status">{copied}</small>}
        </div>
    );
}

const format = (date: string) => new Date(date).toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit" });
const quote = (value: string) => "'" + value.replaceAll("'", "'\\''") + "'";

const label = (name: string | undefined, id: string) => <><bdi>{name || "设备"}</bdi> · {id.slice(0, 8)}</>;

const visibleText = (text: string) => text.replace(/[\u202A-\u202E\u2066-\u2069]/g, c => "\\u" + c.charCodeAt(0).toString(16));

function Proposal({ request, devices }: { request: Request; devices: Device[] }) {
    const summary = visibleText(request.summary);
    let args;
    try { args = JSON.parse(summary); } catch { return <pre>{summary}</pre>; }
    if (request.action === "invoke" && typeof args?.tool === "string" && args.arguments)
        return <div className="proposal">
            <code>{visibleText(args.tool)}</code>
            <small>本次调用参数</small>
            <pre>{visibleText(JSON.stringify(args.arguments, null, 2))}</pre>
        </div>;
    if (request.action === "copy") {
        const endpoint = (end: { environment_id: string; path: string }) =>
            <code>{label(devices.find(d => d.id === end.environment_id)?.name, end.environment_id)} / <bdi>{end.path}</bdi></code>;
        const ends = [args?.source, args?.destination];
        if (ends.every(end => typeof end?.environment_id === "string" && typeof end.path === "string"))
            return <div className="proposal">
                <small>从</small>{endpoint(args.source)}
                <small>复制到（同名则取消）</small>{endpoint(args.destination)}
            </div>;
    }
    if (typeof args?.path !== "string") return <pre>{summary}</pre>;
    return (
        <div className="proposal">
            <code>{args.path}</code>
            {request.action === "edit" && typeof args.oldText === "string" && typeof args.newText === "string" ?
                <>
                    <small>精确匹配原文</small><pre>{args.oldText}</pre>
                    <small>替换为</small><pre>{args.newText || "（删除匹配内容）"}</pre>
                </> : request.action === "write" && typeof args.content === "string" ?
                    <><small>将覆盖同名文件</small><pre>{args.content || "（空文件）"}</pre></> :
                    <pre>{summary}</pre>}
        </div>
    );
}

function Pair({ url, ticket, back }: { url: string; ticket: Invitation; back: () => void }) {
    const pair = "pma-device pair --url " + quote(url) + " --id " + quote(ticket.id);
    return (
        <div className="device-pair">
            <strong>1 · 选择一种接入方式</strong>
            {url.startsWith("ws:") && <p>此地址仅适用于与平台在同一台电脑上配对。</p>}
            <details name="device-kind" open>
                <summary>共享 Debian 电脑上的目录</summary>
                <p>在已安装客户端的电脑上执行。示例创建独立的共享目录，默认只读。需要允许写入时在末尾加上 <code>--writable</code>。</p>
                <CopyField value={"mkdir -m 700 ~/pma-share && " + pair + " --directory ~/pma-share"}/>
                <small>需要开发工具时，配对命令可加 <code>--development</code>。这会开放隔离的 Bash、文件复制和 Skill 简介。请选不含密钥、套接字和敏感文件的专用目录。</small>
            </details>
            <details name="device-kind">
                <summary>隔离运行本地 MCP 服务（stdio）</summary>
                <p>每个服务单独配对和授权，仅开放工具。程序目录 <code>~/pma-scope</code> 只读挂载到 <code>/device</code>。服务无法访问宿主网络，退出后 <code>/tmp</code> 中的文件会丢失。</p>
                <p>在目录外创建 <code>~/scope.json</code>（权限 600），填入实际启动命令和工具名。</p>
                <code className="device-field">{'{"command":"node","args":["/device/server.js"],"tools":["capture"]}'}</code>
                <p>可先运行 <code>pma-device inspect --directory ~/pma-scope --mcp ~/scope.json</code> 查看工具，再执行配对命令。</p>
                <CopyField value={pair + " --directory ~/pma-scope --mcp ~/scope.json --config ~/.config/pi-managed-agents/scope-device.json"} />
                <small>省略 <code>tools</code> 会开放全部工具。工具清单变更后请用新凭据文件重新配对。</small>
            </details>
            <details name="device-kind">
                <summary>{hostLabel}</summary>
                {hostNotice}
                <p>检查和配对都会启动程序。请将程序和配置放在助手无法写入的位置。在 <code>~/phone.json</code>（权限 600）中填写实际路径和参数。</p>
                <code className="device-field">{'{"command":"/usr/local/bin/my-mcp","args":[]}'}</code>
                <p>运行 <code>pma-device inspect --host-mcp ~/phone.json</code> 核对工具。默认开放全部兼容工具，可在配置中加 <code>tools</code> 限定名称。</p>
                <CopyField value={pair + " --host-mcp ~/phone.json --config ~/.config/pi-managed-agents/phone.json"} />
                <small>每个服务单独配对和授权。工具清单变更后请用新凭据文件重新配对。</small>
            </details>
            <details name="device-kind">
                <summary>接入自定义工具设备</summary>
                <small>将以下地址、设备 ID 和下方的一次性配对码填入设备适配器。无需创建新账号或共享目录。</small>
                <code>{url}</code><code>{ticket.id}</code>
            </details>
            <strong>2 · 在设备端粘贴一次性配对码</strong>
            <p>配对码在 {format(ticket.expiresAt)} 失效。请勿发给助手或他人，关闭后无法再次查看。</p>
            <CopyField value={ticket.token} secret />
            <div className="row"><small className="fill">等待设备连接…</small>
                <button className="secondary" onClick={back}>返回设备列表</button>
            </div>
        </div>
    );
}

function Grant({ device, catalog, tree, busy, save, cancel }: {
    device: Device; catalog: Catalog; tree: SessionTree; busy: boolean;
    save: (mode: Mode, crossWorkspace: boolean) => void; cancel: () => void;
}) {
    const [mode, select] = useState<Mode>(device.mode ?? (catalog.personal ? "full" : "read"));
    const [all, choose] = useState(device.crossWorkspace);
    const root = tree.nodes.get(catalog.rootSessionId!);
    const toolsOnly = device.actions.length > 0;
    return (
        <form onSubmit={event => { event.preventDefault(); save(mode, all); }}>
            <strong>{label(device.name, device.id)} · {device.hostMcp ? "本机 MCP" : toolsOnly ? "工具型设备" : device.writable ? "共享目录可写" : "设备仅开放读取"}</strong>
            {device.hostMcp && hostNotice}
            {toolsOnly && <div className="device-info">
                <small>已登记 {device.actions.length} 个工具。说明由设备提供，请核实后授权。</small>
                <div className="device-catalog" tabIndex={0} role="region" aria-label="配对时登记的工具">
                    {device.actions.map(item => <div key={item.name}>
                        <code>{item.name}</code>
                        <small><bdi>{visibleText(item.description)}</bdi></small>
                    </div>)}
                </div>
            </div>}
            <label>设备权限
                <select disabled={busy} value={mode} onChange={event => select(event.target.value as Mode)}>
                    {Object.entries(access).map(([id, [label]]) => <option value={id} key={id}>{label}</option>)}
                </select>
            </label>
            {device.development && <small>开发模式 · 命令可以读取整个项目（含隐藏文件），工具结果会发往云端。</small>}
            <small>{toolsOnly ? toolAccess[mode] : device.development ? developmentAccess[mode] : access[mode][1]}
                {!toolsOnly && !device.writable && mode !== "read" && " 当前设备只读，授权不会解除本地限制。"}</small>
            <div className="device-scope">
                <strong>授权给「<bdi>{root?.title || "会话 " + catalog.rootSessionId!.slice(0, 8)}</bdi>」及全部子助手</strong>
                <p>已有和未来的子助手都将共享此权限，包括委派和定时任务。工具结果会进入云端会话记录。</p>
                <label>
                    <input type="checkbox" checked={all} disabled={busy} onChange={e => choose(e.target.checked)} />
                    允许这组助手跨工作区使用设备
                </label>
                <small>{all ? "切换到其他工作区后，授权仍然有效。" :
                    "仅在根会话的当前工作区「" + (catalog.workspaceName ?? "不可用") + "」生效。"}</small>
            </div>
            <div className="row">
                <button className="secondary" disabled={busy} type="button" onClick={cancel}>取消</button>
                <button className="primary" disabled={busy || (!all && !catalog.workspaceName)}>
                    {device.mode ? "保存权限" : "确认授权"}
                </button>
            </div>
        </form>
    );
}

export default function Devices({ base, url, session, active, tree, version }: {
    base: string; url: string | null; session?: Session; active: boolean; tree: SessionTree; version: number;
}) {
    const [open, show] = useState(false);
    const [catalog, set] = useState<Catalog>();
    const [ticket, invite] = useState<Invitation>();
    const [adding, add] = useState(false);
    const [editing, edit] = useState<{ device: Device; context: Catalog }>();
    const [removing, remove] = useState<string>();
    const [error, fail] = useState("");
    const [busy, wait] = useState(false);
    const pending = useRef<AbortController | null>(null);
    useEffect(() => () => pending.current?.abort(), []);
    const [refresh, reload] = useState(0);
    const path = base + "devices";
    const id = session?.sessionId;
    const [badge, updateBadge] = useState<{ id?: string; count: number }>();
    const count = badge?.id === id ? badge?.count ?? 0 : 0;
    const seen = useRef<{ id?: string; version: number } | null>(null);
    const reset = () => { add(false); invite(undefined); edit(undefined); remove(undefined); fail(""); };
    const read = () => reload(n => n + 1);
    const close = () => {
        pending.current?.abort();
        pending.current = null;
        wait(false);
        reset();
        set(undefined);
        show(false);
    };
    useEffect(() => {
        if (!open && (!id || (seen.current?.id === id && seen.current.version === version))) return;
        const controller = new AbortController();
        const signal = controller.signal;
        let timer: number;
        const load = async () => {
            try {
                const target = path + (id ? "?sessionId=" + id : "");
                if (!open) {
                    const data = await api<{ approvalCount: number }>(target + "&approvalsOnly=1", undefined, signal);
                    if (signal.aborted) return;
                    seen.current = { id, version };
                    updateBadge({ id, count: data.approvalCount });
                    return;
                }
                const data = await api<Catalog>(target, undefined, signal);
                if (signal.aborted) return;
                seen.current = { id, version };
                updateBadge({ id, count: data.approvals.length });
                set(data);
                if (ticket && data.devices.some(d => d.id === ticket.id && d.status !== "pairing")) invite(undefined);
            } catch (error) {
                if (!signal.aborted) fail(explain(error));
            }
            if (!signal.aborted && open && ticket) timer = window.setTimeout(load, 3000);
        };
        void load();
        return () => { controller.abort(); clearTimeout(timer); };
    }, [id, open, path, refresh, version, ticket]);
    useEffect(() => {
        if (!ticket) return;
        const timer = window.setTimeout(() => {
            invite(undefined);
            fail("配对码已失效，请重新配对。");
        }, Date.parse(ticket.expiresAt) - Date.now());
        return () => clearTimeout(timer);
    }, [ticket]);

    async function change(body: Record<string, unknown>, endpoint = path) {
        if (pending.current) return;
        const job = new AbortController();
        pending.current = job;
        wait(true);
        fail("");
        try {
            const response = await api<Invitation>(endpoint, body, job.signal);
            if (job.signal.aborted) return;
            reset();
            if (body.action === "pair") invite(response);
        } catch (error) {
            if (job.signal.aborted) return;
            if (error instanceof Refusal && error.code === 409) {
                reset();
                fail(endpoint !== path ? "请在会话空闲时更改执行环境设置。" :
                    body.action === "pair" ? "设备数量已达上限，请先移除不用的设备。" : "授权或申请已变化，请检查最新内容。");
            } else fail(explain(error));
        } finally {
            if (pending.current === job) {
                pending.current = null;
                wait(false);
                read();
            }
        }
    }

    return (
        <>
            <button className="browse device-button" title="设备与审批" aria-label="设备与审批" onClick={() => show(true)}>
                <MonitorSmartphone /><span>设备</span>
                {count > 0 && <b role="status" aria-label={count + " 项待审批"}>{count}</b>}
            </button>
            {open && <Dialog title="设备与审批" close={close}>
                <div className="devices">
                    {error && <div className="error" role="alert">{error}</div>}
                    {ticket && url ? <Pair url={url} ticket={ticket} back={reset}/> :
                        adding ? <form autoComplete="off" onSubmit={event => {
                            event.preventDefault();
                            const name = String(new FormData(event.currentTarget).get("name")).trim();
                            void change({ action: "pair", name });
                        }}>
                            <label>设备名称
                                <input required autoFocus pattern=".*[^ ].*" name="name" maxLength={64} placeholder="我的 Debian" />
                            </label>
                            <small>配对只建立连接。配对成功后，再选择允许访问的助手。</small>
                            <div className="row">
                                <button disabled={busy} type="button" className="secondary" onClick={reset}>取消</button>
                                <button disabled={busy} className="primary">生成配对码</button>
                            </div>
                        </form> : editing ? <Grant device={editing.device} catalog={editing.context} tree={tree} busy={busy} cancel={reset}
                            save={(mode, crossWorkspace) => void change({ action: "grant", id: editing.device.id, sessionId: id,
                                mode, crossWorkspace, hostMcp: editing.device.hostMcp,
                                workspaceId: editing.context.workspaceId, revision: editing.device.revision })}/> :
                        <>
                            {catalog?.approvals.map(request => (
                                <div className="device-item review" key={request.id}>
                                    <strong>{label(catalog.devices.find(d => d.id === request.deviceId)?.name, request.deviceId)}
                                        {" · " + (actions[request.action] ?? request.action)}</strong>
                                    <small>来自 {tree.addresses.get(request.sessionId) || request.sessionId} · {format(request.expiresAt)} 截止</small>
                                    {request.hostMcp && hostNotice}
                                    <Proposal request={request} devices={catalog.devices} />
                                    <div className="row">
                                        <button className="secondary" disabled={busy} onClick={() => void change({ action: "decide", id: request.id, allow: false })}>拒绝</button>
                                        <button className="primary" disabled={busy} onClick={() =>
                                            void change({ action: "decide", id: request.id, allow: true, hostMcp: request.hostMcp })}>仅允许这一次</button>
                                    </div>
                                </div>
                            ))}
                            {id && catalog && <div className="device-scope">
                                <label>
                                    <input type="checkbox" role="switch" checked={catalog.environmentSelection}
                                        disabled={busy || active} onChange={e => void change({ enabled: e.target.checked },
                                            base + "sessions/" + id + "/environment-selection")} />
                                    允许此会话自主选择执行环境
                                </label>
                                <small>从空闲开始新任务时默认使用云工作区。开启后，仅此会话可切换到已授权设备。
                                    {active && "会话空闲后可修改。"}</small>
                            </div>}
                            <div className="row device-tools">
                                <small className="fill">{id ? "配对与授权分开管理" : "先配对，创建会话后再授权。"}</small>
                                <button title="刷新设备" disabled={busy} onClick={() => { fail(""); read(); }}><RefreshCw /></button>
                                <button disabled={busy || !url} className="primary" onClick={() => { reset(); add(true); }}><Plus /> 配对设备</button>
                            </div>
                            {!catalog && !error && <small>正在读取设备…</small>}
                            {catalog?.devices.length === 0 && <div className="no-devices">
                                <Laptop />
                                <strong>尚未配对设备</strong>
                                <small>配对后，可授权助手使用电脑上的共享目录或设备专属工具。</small>
                            </div>}
                            {catalog?.devices.map(device => (
                                <div className="device-item" key={device.id}>
                                    <div className="row">
                                        <strong className="fill">{label(device.name, device.id)}</strong>
                                        <small className={device.status}>{states[device.status]}</small>
                                    </div>
                                    <small>{device.status === "pairing" ? "等待终端连接" :
                                        (device.actions.length ? (device.hostMcp ? hostLabel : "工具型设备") + " · " + device.actions.length + " 个工具" :
                                            (device.development ? "开发模式 · " : "") + (device.writable ? "共享目录可写" : "只读目录")) + (id ? device.mode ?
                                            " · " + access[device.mode][0] + " · " + (device.crossWorkspace ?
                                                "跨工作区" : device.grantedWorkspaceName ?? "仅限原工作区") : " · 未授权" : "")}</small>
                                    <div className="row device-actions">
                                        {removing === device.id ? (
                                            <>
                                                <small className="fill">将断开设备并撤销所有助手的授权。</small>
                                                <button disabled={busy} onClick={reset}>取消</button>
                                                <button className="error" disabled={busy} onClick={() => void change({ action: "remove", id: device.id })}>确认移除</button>
                                            </>
                                        ) : (
                                            <>
                                                <button title="移除设备" disabled={busy} onClick={() => remove(device.id)}><Trash2 /></button>
                                                <span className="fill"/>
                                                {device.mode && <button className="error" disabled={busy} onClick={() =>
                                                    void change({ action: "ungrant", id: device.id, sessionId: id, revision: device.revision })}>撤销授权</button>}
                                                {id && catalog.rootSessionId && device.status !== "pairing" &&
                                                    <button className="link" disabled={busy} onClick={() => edit({ device, context: catalog })}>{device.mode ? "修改权限" : "授权此助手"}</button>}
                                            </>
                                        )}
                                    </div>
                                </div>
                            ))}
                        </>}
                </div>
            </Dialog>}
        </>
    );
}
