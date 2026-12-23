# Changelog

## 0.1.0-alpha.6

### Fixed

- **A worker no longer exits when a step finishes while it is reconnecting.** The SDK sent the result on a connection that was not open yet, and the error ended the process. The worker now stays up, and the engine asks for that step again on the new connection. As with any step that is cut off, its work may happen twice.
- **An error in a worker's middleware, or a result that is not JSON, no longer ends the worker.** The run gets the error instead.
- **`initialDelayMs` and `maxDelayMs` in a workflow's `retry` work.** The engine did not store them, so every retry used the defaults of 1 second and 30 seconds. They now set the wait after a failed step, and after a try that ran out of time or that the worker answered with an error. The wait counts from the end of the failed try, for a step's own delays too; it counted from the start, so a step longer than its delay ran again at once. Delays set on a single step already worked.
- **The engine refuses a `workflows` schema that another login owns, in whole or in part.** Whoever could create that schema before the engine's first start could add a trigger to it, which then ran with the rights of the engine's login. The engine now stops with "another role owns the schema". See [the database login](README.md#the-database-login).
- **A run no longer waits forever when two engines share one Redis** and the event or child it waits for arrives just as one of them puts it to sleep. The other engine dropped that signal; it now tries again a second later.

### Upgrading from 0.1.0-alpha.5

- The engine adds two columns to its `workflow_definition` table at the first start. After that, 0.1.0-alpha.5 cannot start on the same database.
- Workflows with `initialDelayMs` or `maxDelayMs` start to use them when their worker connects to the new engine, so check the values you set. `maxDelayMs` is 30 seconds unless you set it, also when `initialDelayMs` is longer.
- If the engine stops with "another role owns the schema", have an administrator check the `workflows` schema for triggers and functions the engine did not create, then give the schema and everything in it to the engine's login.
- Go programs that embed the engine:
  - `embed.ErrSchemaForeignOwner` is that refusal, also from `embed.SchemaHead`.
  - In `domain.StateStore`, `RegisterWorkflow` must keep `Retry.InitialDelayMs` and `Retry.MaxDelayMs`, and `ClaimRun` answers `Requeue` for a run another engine holds.
  - A program that keeps the engine's tables in its own schema adds `initial_delay_ms bigint NOT NULL DEFAULT 0` and `max_delay_ms bigint NOT NULL DEFAULT 0` to `workflow_definition`.

## 0.1.0-alpha.5

### Fixed

- **A delayed run keeps its start time.** A run started with `startAfter` began at once when the engine restarted. Its time is now stored in Postgres, so it holds across a restart, and across a pause and resume.
- **Throttled runs stay spread out.** A restart released every run that `throttle` was holding at the same moment. Each held run now keeps the time it was given.
- **Each step has its own three tries.** A step that ran out of time, or whose worker failed, used up one of three tries shared by the whole run, so a long healthy run could fail after three passing problems. The count now starts again once a worker answers.
- **The wait between those tries survives a restart** instead of being cut short by it.
- **A run no longer hangs after the engine is killed while it records a step.** The step stayed `running`, never ran again, and the run never finished. The step now runs again, also in runs that 0.1.0-alpha.4 left in this state. As with any step that is cut off, its work or its `step.emit` may happen twice.
- **`embed.Start` checks the settings.** An engine embedded in a Go program started with settings the `durarun` binary refuses, such as a webhook timeout that is not a number. It now refuses them too, and the error names each variable.
- **Runs accepted while Redis is unreachable start when Redis returns.** Before, they waited for the next engine restart.

### Upgrading from 0.1.0-alpha.4

- The engine adds two columns to its `workflow_run` table at the first start. After that, 0.1.0-alpha.4 cannot start on the same database.
- That first start needs a moment without long transactions on `workflow_run`. If one stays open for over a second, the engine stops with "another install holds the schema"; start it again.
- A run's `attempt` counts every failed try of its life, so it can now be higher than 3.
- Runs in progress continue. A run that 0.1.0-alpha.4 was holding for `startAfter` or `throttle` has no stored time, so it starts at the upgrade.
- Go programs that embed the engine:
  - Build `Options.Settings` from `embed.ConfigFromEnv` or `embed.ConfigFromEnvPrefix`, which fill in every default, then change the fields you need.
  - In `domain.StateStore`, `RecordFailedPass` and `ClearFailedPasses` replace `IncrementRunAttempt`.
  - A program that keeps the engine's tables in its own schema adds `run_after timestamptz` and `failed_passes integer NOT NULL DEFAULT 0` to `workflow_run`.
