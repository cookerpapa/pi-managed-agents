ARG BASE
FROM ${BASE} AS runtime

FROM node:24.22.1-bookworm-slim@sha256:55fb5f5a527ea2c5c4a95f963e48ef90aa38c7b346054fdc8ee9957a2b55d205 AS node-sdk

FROM runtime AS kafka-compiler
USER 0
RUN apt-get update \
    && apt-get install -y --no-install-recommends g++ make patch pkg-config python3 \
       libcurl4-openssl-dev libssl-dev libzstd-dev zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*
COPY --from=node-sdk /usr/local/lib/node_modules/npm/node_modules /toolchain/node_modules
COPY kafka-partition-queues.patch /tmp/kafka-partition-queues.patch
WORKDIR /app/node_modules/@confluentinc/kafka-javascript
RUN node -e 'require("node:assert/strict").equal(require("./package.json").version,"1.10.1")' \
    && patch --fuzz=0 -p1 < /tmp/kafka-partition-queues.patch \
    && sed -i 's/"make", "-j",/"make", "-j4",/' deps/librdkafka.gyp \
    && export CKJS_LINKING=dynamic \
    && node /toolchain/node_modules/node-gyp/bin/node-gyp.js clean \
    && node /toolchain/node_modules/node-gyp/bin/node-gyp.js configure --nodedir=/usr/local \
    && node util/configure.js \
    && make -C build -j4

FROM runtime
USER 0
WORKDIR /app
RUN apt-get update \
    && apt-get install -y --no-install-recommends libcurl4 libssl3 libzstd1 zlib1g \
    && rm -rf /var/lib/apt/lists/* \
    && node -p 'JSON.stringify(require("@confluentinc/kafka-javascript").features)' > /tmp/kafka-features.json
COPY --from=kafka-compiler /app/node_modules/@confluentinc/kafka-javascript/build/Release/confluent-kafka-javascript.node /app/node_modules/@confluentinc/kafka-javascript/build/Release/
COPY --from=kafka-compiler /app/node_modules/@confluentinc/kafka-javascript/build/deps/*.so.1 /app/node_modules/@confluentinc/kafka-javascript/build/deps/
RUN node -e '\
  const assert=require("node:assert/strict"); const kafka=require("@confluentinc/kafka-javascript"); \
  assert.equal(kafka.librdkafkaVersion,"2.15.1"); \
  for (const feature of require("/tmp/kafka-features.json")) assert(kafka.features.includes(feature), "Missing Kafka feature: "+feature); \
  const consumer=new kafka.KafkaConsumer({},{}).getClient(); \
  for (const method of ["splitQueue","pollQueue","releaseQueue"]) assert.equal(typeof consumer[method],"function",method)' \
    && rm /tmp/kafka-features.json
ENV PI_CLOUD_NATIVE_PARTITION_QUEUES=1
