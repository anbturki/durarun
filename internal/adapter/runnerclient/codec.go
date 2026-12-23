package runnerclient

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/anbturki/durarun/protocol"
)

// DecodeResult interprets a runner's status + body: 200 => done with data,
// 206 => new opcodes; both may carry logs (wire v1 wraps the body in an object).
// A 500 still fails the pass via RunnerError, but its body's logs-up-to-throw are
// surfaced so they persist. Other codes are errors (4xx non-retriable, 5xx
// retriable). Shared by the HTTP and connection transports so both map status
// codes and retriability identically.
func DecodeResult(status int, body []byte) (protocol.InvokeResult, error) {
	switch status {
	case http.StatusOK:
		var done struct {
			Data json.RawMessage    `json:"data"`
			Logs []protocol.LogLine `json:"logs"`
		}
		if err := json.Unmarshal(body, &done); err != nil {
			return protocol.InvokeResult{}, fmt.Errorf("decode 200 body: %w", err)
		}
		return protocol.InvokeResult{Done: true, Data: done.Data, Logs: done.Logs}, nil

	case http.StatusPartialContent:
		var part struct {
			Opcodes []protocol.Opcode  `json:"opcodes"`
			Logs    []protocol.LogLine `json:"logs"`
		}
		if err := json.Unmarshal(body, &part); err != nil {
			return protocol.InvokeResult{}, fmt.Errorf("decode 206 body: %w", err)
		}
		return protocol.InvokeResult{Opcodes: part.Opcodes, Logs: part.Logs}, nil

	case http.StatusInternalServerError:
		// The handler threw. Best-effort parse for logs (the body may be non-JSON
		// from a runner that crashed outside serve); fail the pass regardless.
		var fail struct {
			Logs []protocol.LogLine `json:"logs"`
		}
		_ = json.Unmarshal(body, &fail)
		return protocol.InvokeResult{Logs: fail.Logs}, &RunnerError{Status: status, Body: string(body)}

	default:
		return protocol.InvokeResult{}, &RunnerError{Status: status, Body: string(body)}
	}
}

// RunnerError is a non-2xx response from the runner. Retriable reports whether
// the engine should retry (5xx) versus fail the run (4xx).
type RunnerError struct {
	Status int
	Body   string
}

func (e *RunnerError) Error() string {
	return fmt.Sprintf("runner returned %d: %s", e.Status, e.Body)
}

// Retriable reports whether the error is transient.
func (e *RunnerError) Retriable() bool { return e.Status >= 500 }
