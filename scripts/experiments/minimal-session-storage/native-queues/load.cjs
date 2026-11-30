// Use the trial client in this test process without replacing the installed addon.
const trial = require.resolve(process.env.PI_CLOUD_TRIAL_NATIVE_ADDON);
require(trial);
const installed =
  require.resolve("@confluentinc/kafka-javascript/build/Release/confluent-kafka-javascript.node");
require.cache[installed] = require.cache[trial];
