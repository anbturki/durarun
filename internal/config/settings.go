package config

import (
	"fmt"
	"strconv"
	"time"
)

type durationSetting struct {
	name        string
	unit        time.Duration
	least, most int64
	fallback    time.Duration
}

// read refuses before multiplying, so no value overflows a Duration.
func (s durationSetting) read(src source) (time.Duration, error) {
	raw := src.getenv(s.name)
	if raw == "" {
		return s.fallback, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < s.least || n > s.most {
		return s.fallback, fmt.Errorf("%s=%q: want a whole number from %d to %d", src.name(s.name), raw, s.least, s.most)
	}
	return time.Duration(n) * s.unit, nil
}

type intSetting struct {
	name                  string
	least, most, fallback int
}

func (s intSetting) read(src source) (int, error) {
	raw := src.getenv(s.name)
	if raw == "" {
		return s.fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < s.least || n > s.most {
		return s.fallback, fmt.Errorf("%s=%q: want a whole number from %d to %d", src.name(s.name), raw, s.least, s.most)
	}
	return n, nil
}
