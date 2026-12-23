# Changelog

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
