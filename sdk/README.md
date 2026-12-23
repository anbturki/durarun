# durarun

The TypeScript SDK for [Durarun](https://github.com/anbturki/durarun), a durable workflow engine: define workflows and run them in your own worker.

## Install

```sh
bun add durarun
```

The package has no runtime dependencies and runs on Bun or Node 22 and later.

## Define a workflow

```ts
import { defineWorkflow } from "durarun";

export const greet = defineWorkflow<{ name: string }, string>({
  name: "greet",
  triggers: [{ event: "user/signed-up" }],
  handler: async ({ event, step }) =>
    step.run("say-hello", () => `Hello, ${event.data.name}`),
});
```

A step's result is kept by the engine, so a retried or resumed run does not repeat finished steps. Besides `step.run` there are `step.sleep`, `step.sleepUntil`, `step.waitForEvent`, `step.poll`, `step.runWorkflow` and `step.emit`.

## Connect a worker

The worker dials the engine's API and runs the workflows it registers.

```ts
import { connect } from "durarun";
import { greet } from "./greet";

const apiKey = process.env.DURARUN_API_KEY ?? "";

const worker = connect({
  url: "http://127.0.0.1:3931/workflows/v1",
  apiKey,
  app: "quickstart",
  workflows: [greet],
});
```

`worker.close()` waits for the steps in flight, then disconnects.

## More

The [repository README](https://github.com/anbturki/durarun#readme) starts the engine, sends an event and reads the run. This package is in alpha, published as `durarun@next`: its API can change in any release before 1.0.

Licensed under the Apache License 2.0.
