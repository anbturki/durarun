package config

import (
	"errors"
	"fmt"
	"os"

	"github.com/anbturki/durarun/internal/secretfile"
)

// The standalone engine's API keys, as namespace=key entries: inline, or in a file read
// through secretfile.
const (
	EnvAPIKeys     = Prefix + "API_KEYS"
	EnvAPIKeysFile = Prefix + "API_KEYS_FILE"
)

const maxAPIKeysFileBytes = 64 << 10

// APIKeysFromEnv reads the key entries inline or from their file, never both; errors name
// the variables, never a key.
func APIKeysFromEnv() (string, error) {
	inline, path := os.Getenv(EnvAPIKeys), os.Getenv(EnvAPIKeysFile)
	switch {
	case path == "":
		return inline, nil
	case inline != "":
		return "", fmt.Errorf("set at most one of %s and %s", EnvAPIKeys, EnvAPIKeysFile)
	}
	content, err := secretfile.ReadAtMost(path, EnvAPIKeysFile, maxAPIKeysFileBytes)
	if err != nil {
		return "", errors.Join(fmt.Errorf("%s: unreadable", EnvAPIKeysFile), err)
	}
	return string(content), nil
}
