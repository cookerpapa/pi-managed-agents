import { queuedOpeningKey } from "@pi-cloud/protocol";
import type { PiCloudApi } from "./api.ts";
import type { TurnView } from "@pi-cloud/session-client";
import { useInputQueue } from "./PendingInputQueue.tsx";
import { UploadCards } from "./UploadCards.tsx";
import { MessageCopyButton } from "./MessageCopyButton.tsx";
import { ComposerDelivery } from "./ComposerDelivery.tsx";
import { useI18n } from "./i18n.tsx";

export function InitialInputMessage({
  turn,
  api,
  onRetry,
  retryDisabled,
}: {
  turn: TurnView;
  api?: PiCloudApi;
  onRetry?: () => void;
  retryDisabled?: boolean;
}) {
  const { t } = useI18n();
  const queue = useInputQueue();
  const snapshot = queue?.queue;
  const pending = snapshot?.items.find(
    (i) =>
      i.inputId === turn.mailboxInputId ||
      queuedOpeningKey(i) === turn.turnId ||
      (i.inputId === turn.turnId && i.runMailboxPosition !== undefined),
  );
  const inputId = pending?.inputId ?? turn.mailboxInputId ?? turn.turnId;
  const receipt =
    snapshot?.latestRead?.initial &&
    (snapshot.latestRead.openingInputId ?? snapshot.latestRead.turnId) ===
      (turn.mailboxInputId ?? turn.turnId)
      ? "read"
      : pending && snapshot?.latestRead !== undefined && pending.status !== "withdrawing"
        ? "delivered"
        : null;
  return (
    <div className="product-user-message-body initial-input-message" data-input-id={inputId}>
      {turn.openingSource === "agent" && (
        <small data-source="agent" data-agent-receipt="read">
          {t("chat.agentMessage")}
        </small>
      )}
      {turn.scheduledOrigin ? (
        <div
          className="product-scheduled-origin"
          data-scheduled-origin={turn.scheduledOrigin.scheduleId}
          title={new Date(turn.scheduledOrigin.scheduledAt).toLocaleString()}
        >
          {t("schedule.origin")} · {turn.scheduledOrigin.name}
        </div>
      ) : null}
      <UploadCards {...(api ? { api } : {})} {...(turn.uploads ? { uploads: turn.uploads } : {})} />
      {turn.prompt ? <div className="product-user-bubble">{turn.prompt}</div> : null}
      {receipt && !turn.localSubmission ? (
        <small className="input-delivery-receipt" data-receipt={receipt}>
          {t(receipt === "read" ? "queue.read" : "queue.delivered")}
        </small>
      ) : null}
      {turn.localSubmission?.input.uploadIds.length ? (
        <small className="initial-input-attachments">
          {t("composer.sendingAttachments", {
            count: turn.localSubmission.input.uploadIds.length,
          })}
        </small>
      ) : null}
      {turn.localSubmission ? (
        <ComposerDelivery
          value={turn.localSubmission}
          statusOnly
          {...(onRetry ? { onRetry } : {})}
          {...(retryDisabled !== undefined ? { disabled: retryDisabled } : {})}
        />
      ) : null}
      <div className="product-user-message-actions">
        <MessageCopyButton
          copiedLabel={t("turn.copied")}
          label={t("turn.copyUserMessage")}
          text={turn.prompt ?? ""}
        />
      </div>
    </div>
  );
}
