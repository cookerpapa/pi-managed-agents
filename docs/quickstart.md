# Run a local chat session

Start with the web client, a scheduler and one Worker on loopback. This setup writes directly to PostgreSQL. You can add [Kafka](runtime.md#kafka-backed-worker-and-projector) or [sandbox tools](sandboxes.md) in a separate environment.

Use Node.js 24, npm, OpenSSL, a fresh PostgreSQL database and a model endpoint that supports the OpenAI Responses API. Run the commands from the repository root. Set `PMA_DATABASE_URL` to the database URL for a role that can create schemas. Avoid an existing installation or a shared test database.

## Build and configure

```sh
npm ci
npm run build

umask 077
base=$(mktemp -d)
openssl rand -hex 32 > "$base/auth"
openssl rand -hex 32 > "$base/worker"
openssl rand -hex 32 > "$base/live"

export PMA_PUBLIC_ORIGIN=http://127.0.0.1:8320
export PMA_SCHEDULER_URL=ws://127.0.0.1:8318/worker
export PMA_LIVE_SECRET_FILE="$base/live"
export PMA_MODEL_ID='your-model-id'
```

Choose a model ID present in both your endpoint and the pinned Pi catalog. To list the IDs, run `node --input-type=module -e 'import { openaiProvider } from "@earendil-works/pi-ai/providers/openai"; console.log(openaiProvider().getModels().map(m => m.id))'`.

## Install the database

Run the installer once with the release image or checkout. Use the same database for all three services. The installer needs DDL rights. Running roles never repair a missing schema.

```sh
node src/main.ts migrate
```

## Start the three processes

Use the same shell. Wait for the scheduler to print its listening port before starting the other roles.

```sh
PMA_WORKER_SECRET_FILE="$base/worker" node src/main.ts scheduler &
scheduler=$!
```

Adjust the model endpoint and path to a private file containing its client key. Keep this key outside the checkout.

```sh
PMA_PROXY_BASE_URL=http://127.0.0.1:8317/v1 \
PMA_PROXY_API_KEY_FILE=/path/to/model-key \
PMA_WORKER_SECRET_FILE="$base/worker" node src/main.ts worker &
worker=$!

PMA_AUTH_SECRET_FILE="$base/auth" PMA_ALLOW_REGISTRATION=true node src/main.ts accounts &
accounts=$!
```

Open [the local client](http://127.0.0.1:8320), register, sign in and send a message. Refresh the page after the reply. You should see both messages. This example enables registration for local testing. Keep the service on loopback.

When idle, run `kill "$accounts" "$worker"`, wait for them to stop, then run `kill "$scheduler"`. Retain the secret files and their paths if you intend to restart with the same database. For persistent deployments, use [private account provisioning](accounts.md#accounts-and-private-workspaces) and [supervised processes](runtime.md#scheduler-and-worker).
