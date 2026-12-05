import { useRef, useState } from "react";
import type { PiCloudApi } from "./api.ts";
import type { SessionManagementRequest } from "@pi-cloud/protocol";
import { useI18n } from "./i18n.tsx";
import { errorMessage } from "./ui-errors.ts";

export function SessionManagementActions({
  api,
  sessionId,
}: {
  api: PiCloudApi;
  sessionId: string;
}) {
  const { t } = useI18n();
  const [status, setStatus] = useState("");
  const [busy, setBusy] = useState(false);
  const active = useRef(false);
  const pending = useRef(new Map<string, string>());
  async function submit(
    action: SessionManagementRequest["action"],
    scope: SessionManagementRequest["scope"],
  ) {
    if (active.current) return;
    active.current = true;
    setBusy(true);
    const key = ["session-management", sessionId, action, scope].join("/");
    try {
      let operationId = pending.current.get(key);
      try {
        operationId ??= sessionStorage.getItem(key) ?? undefined;
      } catch {}
      operationId ??= crypto.randomUUID();
      pending.current.set(key, operationId);
      try {
        sessionStorage.setItem(key, operationId);
      } catch {}
      const receipt = await api.manageSessions(sessionId, { operationId, action, scope });
      pending.current.delete(key);
      try {
        sessionStorage.removeItem(key);
      } catch {}
      setStatus(
        t(action === "resume" ? "chat.managementResumed" : "chat.managementAccepted", {
          count: receipt.targets.filter((r) => r.result !== "finished").length,
        }),
      );
    } catch (e) {
      setStatus(errorMessage(e, t));
    } finally {
      active.current = false;
      setBusy(false);
    }
  }
  return (
    <details className="session-management-actions">
      <summary aria-label={t("chat.manageAgent")} title={t("chat.manageAgent")}>
        ⋯
      </summary>
      <div>
        <button type="button" disabled={busy} onClick={() => void submit("resume", "session")}>
          {t("chat.resumeAgent")}
        </button>
        <button type="button" disabled={busy} onClick={() => void submit("stop", "subtree")}>
          {t("chat.stopAgents")}
        </button>
        <button type="button" disabled={busy} onClick={() => void submit("resume", "subtree")}>
          {t("chat.resumeAgents")}
        </button>
        {status && <span role="status">{status}</span>}
      </div>
    </details>
  );
}
