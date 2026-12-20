// Package logging builds the engine's slog.Logger from configuration: a
// human-readable text handler for local development and a JSON handler for
// production log aggregation.
package logging

import (
	"io"
	"log/slog"
	"strings"
)

const (
	FormatText = "text"
	FormatJSON = "json"
)

// New returns a logger writing to w in the given format ("text" or "json") at
// the given level ("debug", "info", "warn", "error"); unknown values fall back
// to text and info.
func New(w io.Writer, format, level string) *slog.Logger {
	opts := &slog.HandlerOptions{Level: parseLevel(level)}
	var h slog.Handler
	if IsJSON(format) {
		h = slog.NewJSONHandler(w, opts)
	} else {
		h = slog.NewTextHandler(w, opts)
	}
	return slog.New(h).With("component", "duraton")
}

// IsJSON reports whether the format selects the JSON handler (case-insensitive),
// so callers branch on machine-vs-human output the same way New does.
func IsJSON(format string) bool {
	return strings.EqualFold(format, FormatJSON)
}

func parseLevel(level string) slog.Level {
	switch strings.ToLower(level) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
