// Package clock provides the real-time implementation of domain.Clock.
package clock

import "time"

// System is the production clock.
type System struct{}

func New() System { return System{} }

func (System) Now() time.Time { return time.Now() }
