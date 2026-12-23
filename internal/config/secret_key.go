package config

import (
	"errors"
	"fmt"
	"strings"

	"github.com/anbturki/durarun/internal/secretfile"
)

// EnvSecretKeyFile names a file holding EnvSecretKey's value: owner-only, read through
// secretfile, so the key never sits in the process environment of a container that has
// no shell to read a file into it.
const EnvSecretKeyFile = Prefix + "SECRET_KEY_FILE"

// secretKeyFromEnv reads the sealing key inline or from
// its file, never both; errors name the variables, never the key.
func secretKeyFromEnv(src source) (string, error) {
	inline := src.getenv(EnvSecretKey)
	path := src.getenv(EnvSecretKeyFile)
	if path == "" {
		return inline, nil
	}
	if inline != "" {
		return "", fmt.Errorf("set at most one of %s and %s", src.name(EnvSecretKey), src.name(EnvSecretKeyFile))
	}
	content, err := secretfile.Read(path, src.name(EnvSecretKeyFile))
	if err != nil {
		return "", errors.Join(fmt.Errorf("%s: unreadable", src.name(EnvSecretKeyFile)), err)
	}
	return strings.TrimSpace(string(content)), nil
}
