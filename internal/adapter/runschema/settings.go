package runschema

import (
	"errors"
	"time"
)

// DefaultLockName is the advisory key an install takes when its settings name none.
const DefaultLockName = "durarun.schema.workflows"

// DefaultSettings bound each migration's transaction and serialise installs on the
// engine's own key; an embedder that shares the schema with another installer passes
// that installer's key and bounds instead.
var DefaultSettings = Settings{
	LockName:         DefaultLockName,
	LockTimeout:      time.Second,
	StatementTimeout: 30 * time.Second,
}

var errSettings = errors.New("runschema: install settings need a lock name and positive bounds")

func (s Settings) valid() error {
	if s.LockName == "" || s.LockTimeout <= 0 || s.StatementTimeout <= 0 {
		return errSettings
	}
	return nil
}
