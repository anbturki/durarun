// Package cronparse adapts the engine's port of robfig/cron's parser (robfigcron) to the
// domain.CronParser port: parse a cron expression (optionally carrying a "TZ="/"CRON_TZ="
// prefix) and compute the next scheduled instant.
package cronparse

import (
	"time"

	"github.com/anbturki/durarun/internal/adapter/cronparse/robfigcron"
)

type Parser struct{}

func New() Parser { return Parser{} }

func (Parser) Valid(expr string) error {
	_, err := robfigcron.ParseStandard(expr)
	return err
}

func (Parser) Next(expr string, after time.Time) (time.Time, error) {
	sched, err := robfigcron.ParseStandard(expr)
	if err != nil {
		return time.Time{}, err
	}
	return sched.Next(after), nil
}
