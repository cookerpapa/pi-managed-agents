import { newerCompactObservation } from "@pi-cloud/protocol";
import { useCallback, useEffect, useRef, useState } from "react";
import type { ConversationStatusResource, ConversationCompactResource } from "@pi-cloud/protocol";
import type { PiCloudApi } from "./api.ts";
import { type ReportCommand } from "./composer-commands.ts";

/** Status follows stable context changes while open. */
export function useConversationCommands(api: PiCloudApi, sessionId: string | undefined) {
  const current = useRef(sessionId);
  current.current = sessionId;
  const [panel, setPanel] = useState<ReportCommand | null>(null);
  const opened = useRef<{ sessionId: string; kind: ReportCommand } | null>(null);
  const [report, setReport] = useState<ConversationStatusResource | null>(null);
  const [error, setError] = useState(false),
    [loading, setLoading] = useState(false);
  const [compact, setCompact] = useState<ConversationCompactResource | null>(null),
    compactRef = useRef(compact);
  compactRef.current = compact;
  const refreshTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const reportRequest = useRef<AbortController | null>(null);
  const refreshReport = useCallback(async () => {
    const request = opened.current;
    if (!sessionId || !request || request.sessionId !== sessionId) return false;
    reportRequest.current?.abort();
    const abort = new AbortController();
    reportRequest.current = abort;
    setLoading(true);
    setError(false);
    try {
      const value = await api.getConversationStatus(sessionId, abort.signal);
      if (abort.signal.aborted || current.current !== sessionId || opened.current !== request)
        return false;
      setReport(value);
      return true;
    } catch {
      if (!abort.signal.aborted && current.current === sessionId) setError(true);
      return false;
    } finally {
      if (!abort.signal.aborted && current.current === sessionId) setLoading(false);
    }
  }, [api, sessionId]);
  const acceptedCompact = useCallback((value: ConversationCompactResource) => {
    if (current.current !== value.sessionId) return;
    setCompact((old) =>
      !old || old.sessionId !== value.sessionId || newerCompactObservation(old, value)
        ? value
        : old,
    );
  }, []);
  const clearCompact = useCallback(() => setCompact(null), []);
  useEffect(() => {
    opened.current = null;
    setPanel(null);
    setReport(null);
    setError(false);
    setLoading(false);
    setCompact(null);
    return () => {
      reportRequest.current?.abort();
      clearTimeout(refreshTimer.current);
      refreshTimer.current = undefined;
    };
  }, [sessionId]);
  const notify = useCallback(
    (type: string) => {
      if (
        ![
          "snapshot",
          "model.sampling.started",
          "model.sampling.completed",
          "context.compaction.started",
          "context.compaction.completed",
          "turn.completed",
          "turn.failed",
          "turn.cancelled",
        ].includes(type)
      )
        return;
      if (
        opened.current?.kind !== "status" ||
        (type === "model.sampling.started" && compactRef.current?.state !== "awaiting_placement")
      )
        return;
      if (refreshTimer.current === undefined)
        refreshTimer.current = setTimeout(() => {
          refreshTimer.current = undefined;
          if (opened.current?.kind === "status") void refreshReport();
        }, 100);
    },
    [refreshReport],
  );
  return {
    panel: opened.current?.sessionId === sessionId ? panel : null,
    report: report?.sessionId === sessionId ? report : null,
    error,
    loading,
    compact: compact?.sessionId === sessionId ? compact : null,
    notify,
    refreshReport,
    closePanel() {
      opened.current = null;
      setPanel(null);
      reportRequest.current?.abort();
    },
    openPanel(kind: ReportCommand) {
      if (!sessionId) return Promise.resolve(false);
      opened.current = { sessionId, kind };
      setPanel(kind);
      setReport(null);
      return refreshReport();
    },
    acceptedCompact,
    clearCompact,
  };
}
