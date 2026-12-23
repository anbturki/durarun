package config

import (
	"errors"
	"fmt"
	"strings"

	"github.com/anbturki/durarun/internal/secretfile"
)

// EnvSigningKey is the install signing key every engine-to-runner signature derives from.
const EnvSigningKey = Prefix + "SIGNING_KEY"

// EnvSigningKeyFile names a file holding EnvSigningKey's value, read through secretfile,
// for a container with no shell to read a file into the environment.
const EnvSigningKeyFile = Prefix + "SIGNING_KEY_FILE"

// signingSecretFromEnv reads the install signing key inline or from its file, never both;
// errors name the variables, never the key.
func signingSecretFromEnv(src source, inline string) (string, error) {
	path := src.getenv(EnvSigningKeyFile)
	if path == "" {
		return inline, nil
	}
	if inline != "" {
		return "", fmt.Errorf("set at most one of %s and %s", src.name(EnvSigningKey), src.name(EnvSigningKeyFile))
	}
	content, err := secretfile.Read(path, src.name(EnvSigningKeyFile))
	if err != nil {
		return "", errors.Join(fmt.Errorf("%s: unreadable", src.name(EnvSigningKeyFile)), err)
	}
	return strings.TrimSpace(string(content)), nil
}
