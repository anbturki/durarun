package orchestrator

// RunFailedLogMessage is the one line a failed run writes: its id, namespace and
// RUN_FAILURE_CODES code, never its input, output or error text. Monitoring can count it.
const RunFailedLogMessage = "run failed"
