// Command durarun runs the engine alone on one Postgres database.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/anbturki/durarun/internal/apikeys"
	"github.com/anbturki/durarun/internal/config"
	"github.com/anbturki/durarun/internal/standalone"
)

// probeArg runs the readiness probe in place of the engine.
const probeArg = "probe"

func main() {
	if len(os.Args) > 1 && os.Args[1] == probeArg {
		if !probe() {
			os.Exit(1)
		}
		return
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("durarun stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	settings := config.FromEnv()
	if err := errors.Join(settings.Validate(), settings.ValidateEngine()); err != nil {
		return err
	}
	raw, err := config.APIKeysFromEnv()
	if err != nil {
		return err
	}
	keys, err := apikeys.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s: %w", config.EnvAPIKeys, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	engine, err := standalone.Start(ctx, standalone.Options{Settings: settings, Keys: keys, Log: log})
	if err != nil {
		return err
	}
	defer engine.Close()

	timeouts := settings.Listeners
	front := &http.Server{
		Addr: settings.Addr, Handler: standalone.NewFront(keys, engine.Internal, engine.Connect), MaxHeaderBytes: 1 << 20,
		ReadHeaderTimeout: timeouts.ReadHeader, ReadTimeout: timeouts.Read, WriteTimeout: timeouts.Write, IdleTimeout: timeouts.Idle,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	served := make(chan error, 1)
	go func() { served <- front.ListenAndServe() }()
	log.Info("durarun listening", "addr", settings.Addr, "namespaces", keys.Namespaces())

	var listenErr error
	select {
	case listenErr = <-served:
	case <-ctx.Done():
	}
	stop()
	drain(settings.ShutdownTimeout, front)
	if listenErr != nil && !errors.Is(listenErr, http.ErrServerClosed) {
		return listenErr
	}
	return nil
}

func drain(timeout time.Duration, servers ...*http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for _, s := range servers {
		_ = s.Shutdown(ctx)
	}
}
