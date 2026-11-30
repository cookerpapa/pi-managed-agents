#!/usr/bin/env bash
# Builds a disposable plaintext acceptance client from the lockfile's sources.
# Run at the repository root on Linux with Docker and the matching Node headers.
set -euo pipefail
out=${1:?Specify an empty build directory}
builder=${2:?Specify a Debian Bookworm compiler image with g++, make and python3}
base=${3:?Specify the matched Projector role image}
target=${4:?Specify the output trial Projector image tag}
mkdir -p "$out"
out=$(realpath "$out")
test -z "$(ls -A "$out")"
src=node_modules/@confluentinc/kafka-javascript
test "$(node -p "require('./$src/package.json').version")" = 1.10.1
trial=scripts/experiments/minimal-session-storage/native-queues
cp -aL "$src" "$out/package"
mkdir "$out/node_modules"
cp -aL node_modules/nan "$out/node_modules/"
patch -s --fuzz=0 -d "$out/package" -p1 < "$trial/kafka-javascript-1.10.1.patch"
# The npm source uses unbounded make -j for its vendored library.
sed -i 's/"make", "-j",/"make", "-j4",/' "$out/package/deps/librdkafka.gyp"
nodeprefix=$(dirname "$(dirname "$(realpath "$(command -v node)")")")
docker run --rm --user "$(id -u):$(id -g)" -v "$out:/trial" -v "$nodeprefix:/opt/node:ro" \
  -w /trial/package --entrypoint bash "$builder" -ec '
  export PATH=/opt/node/bin:$PATH CKJS_LINKING=dynamic
  gyp=/opt/node/lib/node_modules/npm/node_modules/node-gyp/bin/node-gyp.js
  node "$gyp" clean
  node "$gyp" configure --nodedir=/opt/node
  node util/configure.js
  make -C build -j4'
ctx="$out/image"
mkdir -p "$ctx/native/Release" "$ctx/native/deps"
cp --parents packages/event-log/src/kafka-{log-consumer,partition-reader}.ts \
  scripts/experiments/minimal-session-storage/independent-session-runtime.mjs "$ctx/"
cp "$out/package/build/Release/confluent-kafka-javascript.node" "$ctx/native/Release/"
cp "$out/package/build/deps/"*.so.1 "$ctx/native/deps/"
docker build -f "$trial/Projector.Dockerfile" --build-arg "PROJECTOR_BASE=$base" -t "$target" "$ctx"
