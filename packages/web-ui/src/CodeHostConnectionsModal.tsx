import { useEffect, useState } from "react";
import type { CodeHostConnectionResource } from "@pi-cloud/protocol";
import { PiCloudApi } from "./api.ts";
import { useI18n } from "./i18n.tsx";
import { errorMessage } from "./ui-errors.ts";

export function CodeHostConnectionsModal(props: {
  api: PiCloudApi;
  workspaceId: string;
  workspaceName: string;
  defaultOrigin?: string;
  onClose(): void;
  onConnected?(): void;
}) {
  const { t } = useI18n();
  const [connections, setConnections] = useState<readonly CodeHostConnectionResource[]>([]);
  const origin = props.defaultOrigin ?? "https://github.com";
  const [token, setToken] = useState("");
  const [busy, setBusy] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    setBusy(true);
    void props.api
      .codeHostConnections(props.workspaceId)
      .then((result) => {
        if (active) setConnections(result.connections);
      })
      .catch((failure: unknown) => {
        if (active) setError(errorMessage(failure, t));
      })
      .finally(() => {
        if (active) setBusy(false);
      });
    return () => {
      active = false;
    };
  }, [props.api, props.workspaceId, t]);

  return (
    <div className="product-modal-backdrop" role="presentation">
      <form
        className="product-workspace-modal product-code-host-modal"
        onSubmit={(event) => {
          event.preventDefault();
          if (busy) return;
          setBusy(true);
          setError(null);
          void props.api
            .connectCodeHost(props.workspaceId, {
              provider: "github",
              origin: origin.trim(),
              accessToken: token,
            })
            .then((result) => {
              setConnections(result.connections);
              setToken("");
              props.onConnected?.();
            })
            .catch((failure: unknown) => setError(errorMessage(failure, t)))
            .finally(() => setBusy(false));
        }}
      >
        <header>
          <div>
            <h2>{t("codeHost.title")}</h2>
            <small>{props.workspaceName}</small>
          </div>
          <button onClick={props.onClose} type="button">
            ×
          </button>
        </header>

        <section className="product-code-host-connections">
          <h3>{t("codeHost.connected")}</h3>
          {connections.length === 0 ? (
            <small>{t("codeHost.empty")}</small>
          ) : (
            connections.map((connection) => (
              <div
                className="product-code-host-connection"
                key={`${connection.provider}:${connection.origin}`}
              >
                <span>
                  <strong>GitHub</strong>
                  <small>{connection.origin}</small>
                </span>
                <button
                  disabled={busy}
                  onClick={() => {
                    setBusy(true);
                    setError(null);
                    void props.api
                      .disconnectCodeHost(props.workspaceId, connection)
                      .then((result) => setConnections(result.connections))
                      .catch((failure: unknown) => setError(errorMessage(failure, t)))
                      .finally(() => setBusy(false));
                  }}
                  type="button"
                >
                  {t("codeHost.disconnect")}
                </button>
              </div>
            ))
          )}
        </section>

        <label>
          <span>{t("codeHost.provider")}</span>
          <span>GitHub</span>
        </label>
        <label>
          <span>{t("codeHost.origin")}</span>
          <input readOnly placeholder="https://github.com" required type="url" value={origin} />
        </label>
        <label>
          <span>{t("codeHost.token")}</span>
          <input
            autoComplete="off"
            disabled={busy}
            minLength={16}
            onChange={(event) => setToken(event.target.value)}
            required
            type="password"
            value={token}
          />
          <small>{t("codeHost.githubHelp")}</small>
        </label>
        {error === null ? null : <div className="product-form-error">{error}</div>}
        <div className="product-workspace-modal-actions">
          <button onClick={props.onClose} type="button">
            {t("common.cancel")}
          </button>
          <button
            className="product-primary-button"
            disabled={busy || token.length < 16}
            type="submit"
          >
            {busy ? t("codeHost.connecting") : t("codeHost.connect")}
          </button>
        </div>
      </form>
    </div>
  );
}
