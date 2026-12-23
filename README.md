# Durarun

Durarun is a durable workflow engine: one Go binary that keeps every run's state in Postgres, while your own workers run the steps.

## What you get

- Steps that run once and keep their result across retries and restarts: `step.run`, `step.sleep`, `step.sleepUntil`, `step.waitForEvent`, `step.poll`, `step.runWorkflow` and `step.emit`.
- Workflows started by an event or a cron schedule.
- Retries with fixed or exponential backoff, and an `onFailure` handler.
- Flow control per workflow: concurrency, throttle, rate limit, debounce, batch, priority, singleton and idempotency.
- Workers that dial the engine over a WebSocket, so they need no open port.
- API keys that each reach one namespace.
- A TypeScript SDK on npm as [`durarun`](sdk/README.md), and Go packages to run the engine inside your own program.

## Quickstart

You need Docker and either [Bun](https://bun.sh) or Node 22 and later. The commands below use Bun.

1. Start the engine and Postgres from the repository root. The engine refuses to start without at least one key.

   ```sh
   export DURARUN_API_KEYS="default=drk_$(openssl rand -hex 32)"
   docker compose up -d --wait
   ```

   The API is at `http://127.0.0.1:3931/workflows/v1`, where workers dial in too, and Postgres is on `127.0.0.1:3932`.

2. Write a worker in a new directory.

   ```sh
   bun add durarun
   export DURARUN_API_KEY="${DURARUN_API_KEYS#default=}"
   ```

   `worker.ts`:

   ```ts
   import { connect, defineWorkflow } from "durarun";

   const apiKey = process.env.DURARUN_API_KEY ?? "";

   const greet = defineWorkflow<{ name: string }, string>({
     name: "greet",
     triggers: [{ event: "user/signed-up" }],
     handler: async ({ event, step }) =>
       step.run("say-hello", () => `Hello, ${event.data.name}`),
   });

   connect({
     url: "http://127.0.0.1:3931/workflows/v1",
     apiKey,
     app: "quickstart",
     workflows: [greet],
   });
   ```

   ```sh
   bun worker.ts
   ```

3. In another terminal with `DURARUN_API_KEY` set, send the event and read the run.

   `send.ts`:

   ```ts
   import { createClient } from "durarun/client";

   const client = createClient({
     url: "http://127.0.0.1:3931/workflows/v1",
     apiKey: process.env.DURARUN_API_KEY ?? "",
   });

   await client.events.send({ name: "user/signed-up", data: { name: "Ada" } });
   await Bun.sleep(1000);
   const { runs } = await client.runs.list({ workflow: "greet" });
   console.log(runs[0]?.status, runs[0]?.result);
   ```

   ```sh
   bun send.ts
   ```

   It prints `succeeded Hello, Ada`. Without the SDK, send the key in an `apikey` header (or as `Authorization: Bearer`) to the same paths:

   ```sh
   curl http://127.0.0.1:3931/workflows/v1/runs -H "apikey: $DURARUN_API_KEY"
   ```

Stop with `docker compose down`; add `-v` to delete the data.

## Configuration

The binary reads its settings from the environment.

| Variable | Default | What it sets |
|---|---|---|
| `DURARUN_API_KEYS` | none, required | `namespace=key` entries, separated by commas or new lines. A key is `drk_` and 32 to 256 letters, digits, `-` or `_` |
| `DURARUN_API_KEYS_FILE` | unset | A file holding the same entries, in place of `DURARUN_API_KEYS` |
| `DURARUN_DATABASE_URL` | none | The Postgres database the engine keeps its state in |
| `DURARUN_ENGINE_ADDR` | `:4717` | The listener for the API at `/workflows/v1` and the workers that dial `/workflows/v1/connect` |
| `DURARUN_SCHEDULER_WORKERS` | `8` | How many runs the engine drives at once |
| `DURARUN_RETENTION_MAX_AGE_DAYS` | `0` | Days finished runs are kept; `0` keeps them |
| `DURARUN_SECRET_KEY` | unset | A hex-encoded 32-byte key that seals stored secrets, such as webhook signing secrets; `DURARUN_SECRET_KEY_FILE` reads it from a file |
| `DURARUN_REDIS_URL` | unset | Moves the queue, rate limiter and telemetry from the engine's memory to Redis |
| `DURARUN_OTEL_ENABLED` | `false` | Exports traces over OpenTelemetry to `DURARUN_OTEL_ENDPOINT` |

An API key grants full read and write on its namespace's workflows; the namespace itself is managed through this configuration and the database, never through the API.

### The database login

Give the engine a database of its own and a login that owns it, not a superuser:

```sql
CREATE ROLE durarun LOGIN PASSWORD 'change-me';
CREATE DATABASE durarun OWNER durarun;
```

The engine creates the `workflows` schema at its first start and owns it. It refuses to start when another login owns that schema or a table in it, because a trigger added there would run with the engine's rights. An owner that already has those rights, such as a superuser, is accepted.

## Embedding in Go

The packages `embed`, `domain`, `protocol` and `enginetest` run the engine inside another Go program. `embed.Start` returns the API and connect handlers to serve on your own listeners.

```sh
go get github.com/anbturki/durarun
```

```go
settings := embed.ConfigFromEnv() // the DURARUN_ variables, or their defaults
settings.DatabaseURL = databaseURL
settings.RevokedKeyTTL = time.Hour

engine, err := embed.Start(ctx, embed.Options{
	Settings:  settings,
	Callers:   keys, // embed.Callers: who may call the API
	Admission: keys, // embed.Admission: which workers may connect
	Reserved:  domain.NoReservedApps{},
	ModelRefs: domain.AnyModelRef{},
	Residents: domain.NoResidentRunners{},
})
```

The standalone binary in `cmd/durarun` is a complete example. Package documentation: [pkg.go.dev/github.com/anbturki/durarun/embed](https://pkg.go.dev/github.com/anbturki/durarun/embed).

## Status

Durarun is in alpha; the current release is the `next` tag on npm (`durarun@next`). It is early: the HTTP API, the SDK and the Go packages can change in any release before 1.0.

## Development

| Part | Commands |
|---|---|
| Engine | `go build ./...`, `go vet ./...`, `golangci-lint run`, and `go test -p 1 -parallel 1 ./...` with `DURARUN_TEST_PG_DSN` naming a throwaway Postgres 18 database and `DURARUN_TEST_REDIS_URL` a throwaway Redis 8 (without it the Redis tests are skipped) |
| SDK | In `sdk/`: `bun install`, `bun run typecheck`, `bun run lint`, `bun run test`, `bun run release:build` and `bun run release:check` |
| Conformance vectors | In `sdk/`: `bun run vectors:generate`; the files in `conformance/` are never edited by hand |

## Contributing, security and licence

- [CONTRIBUTING.md](CONTRIBUTING.md)
- [SECURITY.md](SECURITY.md): report vulnerabilities privately, never in an issue
- Licensed under the [Apache License 2.0](LICENSE); see [NOTICE](NOTICE)
