package config

import (
	"os"
	"strings"
)

// Prefix starts every variable the engine reads.
const Prefix = "DURARUN_"

// source reads the engine's variables under a prefix: Prefix for the engine's own binary,
// an embedder's own for a binary that embeds it.
type source struct{ prefix string }

// name is the variable an Env name is read from under the source's prefix.
func (src source) name(env string) string {
	prefix := src.prefix
	if prefix == "" {
		prefix = Prefix
	}
	return prefix + strings.TrimPrefix(env, Prefix)
}

func (src source) getenv(env string) string { return os.Getenv(src.name(env)) }

func (src source) lookupEnv(env string) (string, bool) { return os.LookupEnv(src.name(env)) }

// EnvName is the variable env (an Env constant) was read from.
func (c Config) EnvName(env string) string { return c.env.name(env) }
