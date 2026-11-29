import type { ConversationStatusResource, ConversationCompactResource } from "@pi-cloud/protocol";
import { useI18n } from "./i18n.tsx";

const labels = {
  queued: "compact.queued",
  summarizing: "compact.summarizing",
  awaiting_placement: "compact.awaiting",
  applied: "compact.applied",
  no_op: "compact.noOp",
  stale: "compact.stale",
  cancelled: "compact.cancelled",
  failed: "compact.failed",
} as const;
export function CompactStatus({
  state,
  instructions,
}: {
  state: ConversationCompactResource["state"];
  instructions?: string;
}) {
  const { t } = useI18n();
  return (
    <div className={`product-compact-status ${state}`} role="status">
      <code title={instructions}>/compact{instructions ? ` ${instructions}` : ""}</code>
      <span>{t(labels[state])}</span>
    </div>
  );
}
export function ConversationStatus({
  value: status,
  loading,
  error,
  onRefresh,
  onClose,
}: {
  value: ConversationStatusResource | null;
  loading: boolean;
  error: boolean;
  onRefresh: () => void;
  onClose: () => void;
}) {
  const { t, language } = useI18n();
  const count = (value: number | null) =>
    value === null ? "—" : new Intl.NumberFormat(language).format(value);
  return (
    <section className="product-usage-panel" role="dialog" aria-label={t("status.title")}>
      <header>
        <strong>/status</strong>
        {status && <span>{status.model.modelId}</span>}
        <button
          type="button"
          onClick={onRefresh}
          disabled={loading}
          aria-label={t("usage.refresh")}
        >
          ↻
        </button>
        <button type="button" onClick={onClose} aria-label={t("usage.close")}>
          ×
        </button>
      </header>
      {error ? <p role="alert">{t("usage.failed")}</p> : null}
      {loading && !status ? <p role="status">{t("usage.loading")}</p> : null}
      {status && (
        <div className="product-usage-context">
          <span>{t("usage.context")}</span>
          <strong>
            ≈ {count(status.context.estimatedTokens)} / {count(status.context.window)}
          </strong>
          {status.context.window && status.context.estimatedTokens !== null ? (
            <progress
              max={status.context.window}
              value={Math.min(status.context.estimatedTokens, status.context.window)}
              aria-label={t("usage.context")}
            />
          ) : null}
          <small>
            {t("usage.threshold")} {count(status.context.compactThreshold)}
          </small>
        </div>
      )}
    </section>
  );
}
