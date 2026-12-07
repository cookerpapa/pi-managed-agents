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
COPY --from=pma-dependencies packages/accounting/package.json packages/accounting/package.json
COPY --from=pma-dependencies packages/cube-completion/package.json packages/cube-completion/package.json
COPY --from=pma-dependencies packages/control-plane/package.json packages/control-plane/package.json
COPY packages/control-plane/tsconfig.json packages/control-plane/tsconfig.json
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
COPY --from=pma-dependencies packages/workspace-runtime/package.json packages/workspace-runtime/package.json
RUN sh scripts/retry-npm-command.sh ci --omit=dev --ignore-scripts \
    && node scripts/install-kafka-native.mjs \
    && node scripts/prepare-json-parser.mjs \
    && node scripts/prepare-json-parser.mjs --check \
    && npm cache clean --force

FROM os-base

ARG PI_CLOUD_VERSION=development
ARG PI_CLOUD_REVISION=unknown
LABEL org.opencontainers.image.title="PiCloud production control plane" \
      org.opencontainers.image.description="Authenticated REST/SSE and remote Supervisor control plane" \
      org.opencontainers.image.version="${PI_CLOUD_VERSION}" \
      org.opencontainers.image.revision="${PI_CLOUD_REVISION}"

ENV NODE_ENV=production
ENV PI_CLOUD_TOOL_RELEASE_ID=${PI_CLOUD_REVISION}:${PI_CLOUD_VERSION}
WORKDIR /app
COPY --from=dependencies /app/node_modules /app/node_modules
COPY --from=dependencies /app/packages /app/packages
COPY --from=pma-dependencies package.json package-lock.json ./
COPY tsconfig.base.json ./
COPY --from=pma-dependencies packages/accounting/package.json packages/accounting/package.json
COPY --from=pma-dependencies packages/cube-completion/package.json packages/cube-completion/package.json
COPY --from=pma-dependencies packages/control-plane/package.json packages/control-plane/package.json
COPY packages/control-plane/tsconfig.json packages/control-plane/tsconfig.json
COPY packages/accounting/src packages/accounting/src
COPY packages/cube-completion/src packages/cube-completion/src
COPY packages/control-plane/src packages/control-plane/src
COPY deploy/helm/pi-cloud-platform/files/model-catalog.json deploy/helm/pi-cloud-platform/files/model-catalog.json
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
COPY packages/runtime-core/src packages/runtime-core/src
COPY --from=pma-dependencies packages/sandbox-control/package.json packages/sandbox-control/package.json
COPY packages/sandbox-control/src packages/sandbox-control/src
COPY --from=pma-dependencies packages/subagent-control/package.json packages/subagent-control/package.json
COPY packages/subagent-control/src packages/subagent-control/src
COPY --from=pma-dependencies packages/workspace-runtime/package.json packages/workspace-runtime/package.json
COPY packages/workspace-runtime/src packages/workspace-runtime/src
# Serving sources and disk-loaded assets for the matched independent Session cutover.
COPY scripts/experiments/minimal-session-storage/agent-configuration.mjs \
  scripts/experiments/minimal-session-storage/bash-intent-log.mjs \
  scripts/experiments/minimal-session-storage/flow-display-coverage.sql \
  scripts/experiments/minimal-session-storage/session-mail-pause.sql \
  scripts/experiments/minimal-session-storage/control-turn-admission.sql \
  scripts/experiments/minimal-session-storage/ordered-stop.sql \
  scripts/experiments/minimal-session-storage/session-stop-position.sql \
  scripts/experiments/minimal-session-storage/session-control-actions.sql \
  scripts/experiments/minimal-session-storage/stop-publication.mjs \
  scripts/experiments/minimal-session-storage/session-management.mjs \
  scripts/experiments/minimal-session-storage/flow-message-layout.sql \
  scripts/experiments/minimal-session-storage/message-positions.sql \
  scripts/experiments/minimal-session-storage/flow-projection.sql \
  scripts/experiments/minimal-session-storage/flow-message-reads.sql \
  scripts/experiments/minimal-session-storage/catalog-history.sql \
  scripts/experiments/minimal-session-storage/child-outcomes.mjs \
  scripts/experiments/minimal-session-storage/conversation-world.mjs \
  scripts/experiments/minimal-session-storage/family-inboxes.mjs \
  scripts/experiments/minimal-session-storage/flow-page-turns.sql \
  scripts/experiments/minimal-session-storage/flow-segments.sql \
  scripts/experiments/minimal-session-storage/flow-transcript-points.sql \
  scripts/experiments/minimal-session-storage/fork-input-assets.sql \
  scripts/experiments/minimal-session-storage/fork-layout.sql \
  scripts/experiments/minimal-session-storage/fork-maintenance.sql \
  scripts/experiments/minimal-session-storage/fork-pin.sql \
  scripts/experiments/minimal-session-storage/fork-storage.mjs \
  scripts/experiments/minimal-session-storage/flow-identities.mjs \
  scripts/experiments/minimal-session-storage/fork-sql.mjs \
  scripts/experiments/minimal-session-storage/independent-session-leases.mjs \
  scripts/experiments/minimal-session-storage/independent-session-leases.sql \
  scripts/experiments/minimal-session-storage/writer-text.mjs \
  scripts/experiments/minimal-session-storage/kafka-draft-log.mjs \
  scripts/experiments/minimal-session-storage/draft-changelog.mjs \
  scripts/experiments/minimal-session-storage/flow-seal.mjs \
  scripts/experiments/minimal-session-storage/independent-session-runtime.mjs \
  scripts/experiments/minimal-session-storage/legacy-claim-sql.mjs \
  scripts/experiments/minimal-session-storage/session-mail-boundaries.sql \
  scripts/experiments/minimal-session-storage/compact-mail.sql \
  scripts/experiments/minimal-session-storage/mailbox-claims.sql \
  scripts/experiments/minimal-session-storage/moving-checkpoint.mjs \
  scripts/experiments/minimal-session-storage/normal-root-projection.mjs \
  scripts/experiments/minimal-session-storage/native-recovery.mjs \
  scripts/experiments/minimal-session-storage/independent-workspace-projection.mjs \
  scripts/experiments/minimal-session-storage/open-segment-native.mjs \
  scripts/experiments/minimal-session-storage/project-record.mjs \
  scripts/experiments/minimal-session-storage/projection-statements.mjs \
  scripts/experiments/minimal-session-storage/ready-projection-sql.mjs \
  scripts/experiments/minimal-session-storage/ready-projection.mjs \
  scripts/experiments/minimal-session-storage/retained-projection.sql \
  scripts/experiments/minimal-session-storage/retained-family-read.mjs \
  scripts/experiments/minimal-session-storage/root-presentation-frame.mjs \
  scripts/experiments/minimal-session-storage/root-projection-handoff.mjs \
  scripts/experiments/minimal-session-storage/schema.sql \
  scripts/experiments/minimal-session-storage/segment-delegation-service.mjs \
  scripts/experiments/minimal-session-storage/segment-session-commands.mjs \
  scripts/experiments/minimal-session-storage/segment-disk-history.mjs \
  scripts/experiments/minimal-session-storage/segment-history-reader.mjs \
  scripts/experiments/minimal-session-storage/segment-input-api.mjs \
  scripts/experiments/minimal-session-storage/segment-inputs.mjs \
  scripts/experiments/minimal-session-storage/segment-mail-reader.mjs \
  scripts/experiments/minimal-session-storage/segment-schema.mjs \
  scripts/experiments/minimal-session-storage/segment-wake.mjs \
  scripts/experiments/minimal-session-storage/segment-warm-history.mjs \
  scripts/experiments/minimal-session-storage/session-defaults.mjs \
  scripts/experiments/minimal-session-storage/history-input-display.sql \
  scripts/experiments/minimal-session-storage/native-object-history.sql \
  scripts/experiments/minimal-session-storage/settled-history-boundary.sql \
  scripts/experiments/minimal-session-storage/web-history.sql \
  scripts/experiments/minimal-session-storage/cache-seal.sql \
  scripts/experiments/minimal-session-storage/locality-wakes.sql \
  scripts/experiments/minimal-session-storage/serial-compact-inbox.sql \
  scripts/experiments/minimal-session-storage/session-inputs.sql \
  scripts/experiments/minimal-session-storage/session-prefix.mjs \
  scripts/experiments/minimal-session-storage/settled-family-base.mjs \
  scripts/experiments/minimal-session-storage/steer-hint.mjs \
  scripts/experiments/minimal-session-storage/subagent-deliveries.sql \
  scripts/experiments/minimal-session-storage/tool-grant-prefix.mjs \
  scripts/experiments/minimal-session-storage/turn-ready.sql \
  scripts/experiments/minimal-session-storage/turn-snapshots.sql \
  scripts/experiments/minimal-session-storage/fork-ranges.sql \
  scripts/experiments/minimal-session-storage/turn-history-layout.sql \
  scripts/experiments/minimal-session-storage/retire-turn-display.sql \
  scripts/experiments/minimal-session-storage/display-history.sql \
  scripts/experiments/minimal-session-storage/usage-study.mjs \
  scripts/experiments/minimal-session-storage/wake-channel.mjs \
  scripts/experiments/minimal-session-storage/workspace-operation-router.mjs \
  scripts/experiments/minimal-session-storage/workspace-operations.mjs \
  scripts/experiments/minimal-session-storage/workspace-route-spans.mjs \
  scripts/experiments/minimal-session-storage/writer-seals.sql \
  scripts/experiments/minimal-session-storage/seal-settlement.sql scripts/experiments/minimal-session-storage/
COPY scripts/serving/independent-session/execution-scopes.sql \
  scripts/serving/independent-session/session-default-reads.sql \
  scripts/serving/independent-session/elastic-turn-retirement.sql \
  scripts/serving/independent-session/physical-turn-binding.sql \
  scripts/serving/independent-session/reviewed-history.sql \
  scripts/serving/independent-session/accepted-review.mjs \
  scripts/serving/independent-session/session-directories.sql \
  scripts/serving/independent-session/binding-environments.sql \
  scripts/serving/independent-session/reviewed-history.mjs \
  scripts/serving/independent-session/prepared-history-prune.sql \
  scripts/serving/independent-session/ordered-prune.sql \
  scripts/serving/independent-session/granted-resource-binding.sql \
  scripts/serving/independent-session/workspace-compute-grants.sql \
  scripts/serving/independent-session/legacy-retirement.mjs \
  scripts/serving/independent-session/merge-sessions.mjs \
  scripts/serving/independent-session/retire-projects.mjs \
  scripts/serving/independent-session/observer-cutover.mjs \
  scripts/serving/independent-session/observation-mode.mjs \
  scripts/serving/independent-session/projection-notices.mjs \
  scripts/serving/independent-session/projection-bounds.mjs \
  scripts/serving/independent-session/observed-session-control.mjs \
  scripts/serving/independent-session/observed-session-facts.mjs \
  scripts/serving/independent-session/observed-tool-delivery.mjs \
  scripts/serving/independent-session/observed-tool-execution.mjs \
  scripts/serving/independent-session/session-observation-store.mjs \
  scripts/serving/independent-session/session-observers.mjs \
  scripts/serving/independent-session/session-observer-routing.mjs \
  scripts/serving/independent-session/observed-tool-delivery.sql \
  scripts/serving/independent-session/session-observation.sql \
  scripts/serving/independent-session/unified-observation.sql \
  scripts/serving/independent-session/retire-partition-settlement.sql \
  scripts/serving/independent-session/batched-flow-append.sql \
  scripts/serving/independent-session/compact-admission.mjs \
  scripts/serving/independent-session/api.mjs \
  scripts/serving/independent-session/config.mjs \
  scripts/serving/independent-session/control-settlement.mjs \
  scripts/serving/independent-session/ordered-prune.mjs \
  scripts/serving/independent-session/history-collection.mjs \
  scripts/serving/independent-session/migrate.mjs \
  scripts/serving/independent-session/process.mjs \
  scripts/serving/independent-session/projector.mjs \
  scripts/serving/independent-session/schedules.mjs \
  scripts/serving/independent-session/subagents.mjs \
  scripts/serving/independent-session/turn-references.sql scripts/serving/independent-session/
RUN node --import tsx --input-type=module --eval "await import('@pi-cloud/sandbox-control/runtime'); await import('@pi-cloud/sandbox-control/session-runtime'); await import('@pi-cloud/runtime-core/session-projector')" \
    && rm -rf /usr/local/lib/node_modules/npm \
    && rm -f /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack

STOPSIGNAL SIGTERM
USER 1000:1000
ENTRYPOINT ["node", "/app/node_modules/tsx/dist/cli.mjs", "--tsconfig", "/app/packages/control-plane/tsconfig.json"]
CMD ["/app/packages/control-plane/src/main.ts"]
