package main

import (
	"context"
	"listener/internal/app"
	"listener/internal/config"
	"listener/internal/lib/logger/setup"
	"listener/internal/lib/logger/sl"
	"log/slog"
	"os/signal"
	"syscall"
)

func main() {
	cfg := config.MustLoad()

	log := setup.SetupLogger(cfg.Env)

	log.Info("starting application", slog.String("env", cfg.Env))

	application, err := app.New(log, cfg)
	if err != nil {
		log.Error("failed to start application", sl.Err(err))
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	application.Listen(ctx)

	application.Stop()
}
