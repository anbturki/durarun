// Package redistelemetry fans committed timeline frames across engines over Redis
// pub/sub, so a clustered deployment streams without the DB-tail poll latency. It is
// best-effort: a dropped frame costs latency, not correctness. Local fan-out reuses
// telemetrybus.
package redistelemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/telemetrybus"
	"github.com/anbturki/durarun/internal/redact"

	"github.com/redis/go-redis/v9"
)

const (
	channel        = "duraton:telemetry"
	connectTimeout = 5 * time.Second
	publishTimeout = 2 * time.Second
	// PublishTimeline runs on the store's post-commit path, so it must never block on
	// Redis I/O; a full buffer drops instead.
	publishBuffer = 256
)

type Bus struct {
	rdb   *redis.Client
	local *telemetrybus.Bus
	log   *slog.Logger
	out   chan []byte
	sub   *redis.PubSub
	done  chan struct{}
	wg    sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

var _ domain.TelemetryAdapter = (*Bus)(nil)

func New(url string, log *slog.Logger) (*Bus, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", redact.Err(url, err))
	}
	rdb := redis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("ping redis: %w", redact.Err(url, err))
	}

	b := &Bus{
		rdb:   rdb,
		local: telemetrybus.New(),
		log:   log,
		out:   make(chan []byte, publishBuffer),
		sub:   rdb.Subscribe(context.Background(), channel),
		done:  make(chan struct{}),
	}
	b.wg.Add(2)
	go b.publishLoop()
	go b.receiveLoop()
	return b, nil
}

// PublishTimeline hands the frame to the outbound loop and returns at once; a full
// buffer drops it. Same-engine subscribers receive it back through the Redis
// subscription, so local and cross-engine delivery share one path.
func (b *Bus) PublishTimeline(f domain.TelemetryFrame) {
	data, err := json.Marshal(f)
	if err != nil {
		return
	}
	select {
	case b.out <- data:
	default:
	}
}

func (b *Bus) Capabilities() []domain.TelemetryCapability {
	return []domain.TelemetryCapability{domain.TelemetryCapabilityCrossEngine}
}

func (b *Bus) Health(ctx context.Context) error { return b.rdb.Ping(ctx).Err() }

func (b *Bus) SubscribeTimeline() (<-chan domain.TelemetryFrame, func()) {
	return b.local.SubscribeTimeline()
}

func (b *Bus) publishLoop() {
	defer b.wg.Done()
	for {
		select {
		case <-b.done:
			return
		case data := <-b.out:
			ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
			if err := b.rdb.Publish(ctx, channel, data).Err(); err != nil {
				b.log.Warn("telemetry publish dropped", "err", err)
			}
			cancel()
		}
	}
}

func (b *Bus) receiveLoop() {
	defer b.wg.Done()
	ch := b.sub.Channel()
	for {
		select {
		case <-b.done:
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			var f domain.TelemetryFrame
			if err := json.Unmarshal([]byte(msg.Payload), &f); err != nil {
				continue
			}
			b.local.PublishTimeline(f)
		}
	}
}

func (b *Bus) Close() error {
	b.closeOnce.Do(func() {
		close(b.done)
		_ = b.sub.Close()
		b.wg.Wait()
		b.closeErr = b.rdb.Close()
	})
	return b.closeErr
}
