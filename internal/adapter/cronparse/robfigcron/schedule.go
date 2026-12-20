// Ported from github.com/robfig/cron/v3 v3.0.1 (cron.go, the Schedule interface only), MIT,
// Copyright (C) 2012 Rob Figueiredo; see LICENSE in this directory.

package robfigcron

import "time"

// Schedule describes a job's duty cycle.
type Schedule interface {
	// Next returns the next activation time, later than the given time.
	// Next is invoked initially, and then each time the job is run.
	Next(time.Time) time.Time
}
