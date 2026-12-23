// Package standalone runs the engine alone on one Postgres database, its callers and
// runners admitted by the API keys its configuration names.
package standalone

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/embed"
	"github.com/anbturki/durarun/internal/apikeys"
)

// revokedKeyTTL is how long a key whose sockets were closed stays refused new ones; a key
// removed from the configuration is refused from the next start on.
const revokedKeyTTL = time.Hour

var errNoKeys = errors.New("standalone: a keyring with at least one key is required")

// Options are what the standalone engine runs with.
type Options struct {
	Settings embed.Config
	Keys     *apikeys.Keyring
	Log      *slog.Logger
}

// Start installs the run schema, opens the engine on Settings.DatabaseURL, creates every
// namespace a key names, recovers the runs in flight and starts the sweeps.
func Start(ctx context.Context, o Options) (*embed.Engine, error) {
	if o.Keys == nil || o.Keys.Len() == 0 {
		return nil, errNoKeys
	}
	settings := o.Settings
	settings.RevokedKeyTTL = revokedKeyTTL
	return embed.Start(ctx, embed.Options{
		Settings:  settings,
		Log:       o.Log,
		Callers:   o.Keys,
		Admission: o.Keys,
		Reserved:  domain.NoReservedApps{},
		ModelRefs: domain.AnyModelRef{},
		Residents: domain.NoResidentRunners{},
		Loops: func(ctx context.Context, b embed.Built) ([]embed.Loop, error) {
			return loops(ctx, b, o.Keys.Namespaces())
		},
	})
}

func loops(ctx context.Context, b embed.Built, namespaces []string) ([]embed.Loop, error) {
	for _, id := range namespaces {
		if _, err := b.Store.EnsureNamespace(ctx, domain.NamespaceSpec{ID: id}); err != nil {
			return nil, err
		}
	}
	if err := b.Recover(ctx); err != nil {
		return nil, err
	}
	s := b.Sweeps
	sweeps := []embed.Sweep{s.LeaseExpiry, s.Cron, s.Schedule, s.Debounce, s.Batch, s.WebhookDelivery, s.Dedupe, s.Retention, s.StateBytes}
	runs := make([]embed.Loop, 0, len(sweeps))
	for _, sweep := range sweeps {
		runs = append(runs, ticker{sweep: sweep})
	}
	return runs, nil
}

// ticker runs a sweep's pass every period: Every when the sweep has one, else its Floor.
type ticker struct{ sweep embed.Sweep }

func (t ticker) Run(ctx context.Context) {
	period := t.sweep.Every
	if period <= 0 {
		period = t.sweep.Floor
	}
	tick := time.NewTicker(period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			t.sweep.Pass(ctx)
		}
	}
}
