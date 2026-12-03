FROM node:24.22.1-bookworm-slim@sha256:55fb5f5a527ea2c5c4a95f963e48ef90aa38c7b346054fdc8ee9957a2b55d205 AS os-base
COPY scripts/install-node-os-security-updates.sh scripts/install-host-os-security-updates.sh /tmp/
RUN sh /tmp/install-host-os-security-updates.sh && sh /tmp/install-node-os-security-updates.sh \
    && rm /tmp/install-node-os-security-updates.sh /tmp/install-host-os-security-updates.sh

FROM os-base AS dependencies

WORKDIR /app
COPY --from=pma-dependencies package.json package-lock.json ./
COPY tsconfig.base.json ./
COPY scripts/prepare-json-parser.mjs scripts/install-kafka-native.mjs scripts/
COPY scripts/retry-npm-command.sh scripts/retry-npm-command.sh
COPY --from=pma-dependencies packages/session-attachments/package.json packages/session-attachments/package.json
COPY --from=pma-dependencies packages/database/package.json packages/database/package.json
COPY --from=pma-dependencies packages/domain/package.json packages/domain/package.json
COPY --from=pma-dependencies packages/event-log/package.json packages/event-log/package.json
COPY --from=pma-dependencies packages/observability/package.json packages/observability/package.json
COPY --from=pma-dependencies packages/pi-session-postgres/package.json packages/pi-session-postgres/package.json
COPY --from=pma-dependencies packages/protocol/package.json packages/protocol/package.json
COPY --from=pma-dependencies packages/runtime-core/package.json packages/runtime-core/package.json
COPY --from=pma-dependencies packages/sandbox-control/package.json packages/sandbox-control/package.json
COPY --from=pma-dependencies packages/subagent-control/package.json packages/subagent-control/package.json
COPY --from=pma-dependencies packages/sandbox-supervisor/package.json packages/sandbox-supervisor/package.json
COPY --from=pma-dependencies packages/supervisor-host/package.json packages/supervisor-host/package.json
COPY packages/supervisor-host/tsconfig.json packages/supervisor-host/tsconfig.json
COPY --from=pma-dependencies packages/workspace-runtime/package.json packages/workspace-runtime/package.json
RUN sh scripts/retry-npm-command.sh ci --omit=dev --ignore-scripts \
    && node scripts/install-kafka-native.mjs \
    && node scripts/prepare-json-parser.mjs \
    && node scripts/prepare-json-parser.mjs --check \
    && npm cache clean --force

FROM os-base

ARG PI_CLOUD_VERSION=development
ARG PI_CLOUD_REVISION=unknown
LABEL org.opencontainers.image.title="Pi Managed Agents Worker" \
      org.opencontainers.image.description="Credentialed Pi Agent Runner without Docker or user tool execution" \
      org.opencontainers.image.version="${PI_CLOUD_VERSION}" \
      org.opencontainers.image.revision="${PI_CLOUD_REVISION}"

ENV NODE_ENV=production
WORKDIR /app
COPY --from=dependencies /app/node_modules /app/node_modules
COPY --from=pma-dependencies package.json package-lock.json ./
COPY tsconfig.base.json ./
COPY --from=pma-dependencies packages/session-attachments/package.json packages/session-attachments/package.json
COPY --from=pma-dependencies packages/database/package.json packages/database/package.json
COPY packages/session-attachments/src packages/session-attachments/src
COPY packages/database/src packages/database/src
COPY --from=pma-dependencies packages/domain/package.json packages/domain/package.json
COPY packages/domain/src packages/domain/src
COPY --from=pma-dependencies packages/event-log/package.json packages/event-log/package.json
COPY --from=pma-dependencies packages/observability/package.json packages/observability/package.json
COPY packages/event-log/src packages/event-log/src
COPY packages/observability/src packages/observability/src
COPY --from=pma-dependencies packages/pi-session-postgres/package.json packages/pi-session-postgres/package.json
COPY packages/pi-session-postgres/src packages/pi-session-postgres/src
COPY --from=pma-dependencies packages/protocol/package.json packages/protocol/package.json
COPY packages/protocol/src packages/protocol/src
COPY --from=pma-dependencies packages/runtime-core/package.json packages/runtime-core/package.json
COPY packages/runtime-core/src/accepted-fact.ts \
  packages/runtime-core/src/direct-session-kafka.ts \
  packages/runtime-core/src/durable-session-publisher.ts \
  packages/runtime-core/src/environment-failure.ts \
  packages/runtime-core/src/execution-log-topic.ts \
  packages/runtime-core/src/execution-publication.ts \
  packages/runtime-core/src/execution-stream-seal.ts \
  packages/runtime-core/src/kafka-accepted-fact.ts \
  packages/runtime-core/src/pi-session-worker-ownership.ts \
  packages/runtime-core/src/prepare-execution-fact.ts \
  packages/runtime-core/src/quarantined-session-recovery.ts \
  packages/runtime-core/src/run-cancellation-executor.ts \
  packages/runtime-core/src/run-executor.ts \
  packages/runtime-core/src/run-readiness.ts \
  packages/runtime-core/src/run-skill-catalog.ts \
  packages/runtime-core/src/run-state.ts \
  packages/runtime-core/src/session-lease-coordinator.ts \
  packages/runtime-core/src/session-lease-release.ts \
  packages/runtime-core/src/session-log-envelope.ts \
  packages/runtime-core/src/tool-invocation-fact.ts \
  packages/runtime-core/src/worker-execution-log.ts \
  packages/runtime-core/src/
COPY --from=pma-dependencies packages/sandbox-control/package.json packages/sandbox-control/package.json
COPY packages/sandbox-control/src/sandbox-control-client.ts packages/sandbox-control/src/sandbox-control-client.ts
COPY packages/sandbox-control/src/upload-http.ts packages/sandbox-control/src/upload-http.ts
COPY packages/sandbox-control/src/workspace-file-transfer-http.ts packages/sandbox-control/src/workspace-file-transfer-http.ts
COPY --from=pma-dependencies packages/subagent-control/package.json packages/subagent-control/package.json
COPY packages/subagent-control/src packages/subagent-control/src
COPY --from=pma-dependencies packages/sandbox-supervisor/package.json packages/sandbox-supervisor/package.json
COPY packages/sandbox-supervisor/src packages/sandbox-supervisor/src
COPY --from=pma-dependencies packages/supervisor-host/package.json packages/supervisor-host/package.json
COPY packages/supervisor-host/tsconfig.json packages/supervisor-host/tsconfig.json
COPY packages/supervisor-host/src packages/supervisor-host/src
COPY --from=pma-dependencies packages/workspace-runtime/package.json packages/workspace-runtime/package.json
COPY packages/workspace-runtime/src packages/workspace-runtime/src
# Serving sources and disk-loaded assets for the matched independent Session cutover.
COPY packages/runtime-core/src/control-tool-catalog.ts \
  packages/runtime-core/src/tool-catalog-reader.ts packages/runtime-core/src/
COPY scripts/experiments/minimal-session-storage/agent-configuration.mjs \
  scripts/experiments/minimal-session-storage/continuation-environment.mjs \
  scripts/experiments/minimal-session-storage/conversation-world.mjs \
  scripts/experiments/minimal-session-storage/family-inboxes.mjs \
  scripts/experiments/minimal-session-storage/family-presentation.mjs \
  scripts/experiments/minimal-session-storage/flow-identities.mjs \
  scripts/experiments/minimal-session-storage/fork-sql.mjs \
  scripts/experiments/minimal-session-storage/independent-session-leases.mjs \
  scripts/experiments/minimal-session-storage/legacy-claim-sql.mjs \
  scripts/experiments/minimal-session-storage/mailbox-claims.mjs \
  scripts/experiments/minimal-session-storage/moving-checkpoint.mjs \
  scripts/experiments/minimal-session-storage/native-recovery.mjs \
  scripts/experiments/minimal-session-storage/independent-workspace-projection.mjs \
  scripts/experiments/minimal-session-storage/seal-observer.mjs \
  scripts/experiments/minimal-session-storage/open-segment-native.mjs \
  scripts/experiments/minimal-session-storage/projection-statements.mjs \
  scripts/experiments/minimal-session-storage/ready-projection-sql.mjs \
  scripts/experiments/minimal-session-storage/retained-family-read.mjs \
  scripts/experiments/minimal-session-storage/segment-disk-history.mjs \
  scripts/experiments/minimal-session-storage/segment-history-reader.mjs \
  scripts/experiments/minimal-session-storage/segment-history-sqlite.mjs \
  scripts/experiments/minimal-session-storage/segment-compact-worker.mjs \
  scripts/experiments/minimal-session-storage/segment-input-worker.mjs \
  scripts/experiments/minimal-session-storage/segment-mail-reader.mjs \
  scripts/experiments/minimal-session-storage/segment-wake.mjs \
  scripts/experiments/minimal-session-storage/segment-warm-history.mjs \
  scripts/experiments/minimal-session-storage/segment-worker-tools.mjs \
  scripts/experiments/minimal-session-storage/segment-workspace-tools.mjs \
  scripts/experiments/minimal-session-storage/session-prefix.mjs \
  scripts/experiments/minimal-session-storage/steer-hint.mjs \
  scripts/experiments/minimal-session-storage/turn-binding.mjs \
  scripts/experiments/minimal-session-storage/wake-channel.mjs \
  scripts/experiments/minimal-session-storage/workspace-operations.mjs scripts/experiments/minimal-session-storage/
COPY scripts/serving/independent-session/directories.mjs \
  scripts/serving/independent-session/config.mjs \
  scripts/serving/independent-session/process.mjs \
  scripts/serving/independent-session/worker.mjs scripts/serving/independent-session/
RUN test ! -e /app/packages/control-plane && test ! -e /app/packages/accounting \
    && cd /app/packages/supervisor-host \
    && node --import tsx --input-type=module --eval "await import('./src/runtime.ts'); await import('./src/tools/worker-tool-runtime.ts'); await import('@pi-cloud/runtime-core/direct-session-kafka'); await import('@pi-cloud/sandbox-supervisor'); await import('@earendil-works/pi-durable')" \
    && cd /app/packages/sandbox-control \
    && node --input-type=module --eval "await import('undici')" \
    && rm -rf /usr/local/lib/node_modules/npm \
    && rm -f /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack

STOPSIGNAL SIGTERM
USER 1000:1000
ENTRYPOINT ["node", "/app/node_modules/tsx/dist/cli.mjs", "--tsconfig", "/app/packages/supervisor-host/tsconfig.json"]
CMD ["/app/packages/supervisor-host/src/main.ts"]
