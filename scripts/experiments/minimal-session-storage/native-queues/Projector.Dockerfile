ARG PROJECTOR_BASE
FROM ${PROJECTOR_BASE}
COPY packages /app/packages/
COPY scripts /app/scripts/
COPY native/ /app/node_modules/@confluentinc/kafka-javascript/build/
