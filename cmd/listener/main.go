package main

import (
	"context"
	"fmt"
	"listener/internal/app"
	"listener/internal/app/outbox/runner"
	"listener/internal/clients/writer"
	"listener/internal/config"
	"listener/internal/lib/logger/setup"
	"listener/internal/listener/donate"
	"listener/internal/listener/subscription"
	"listener/internal/storage/postgres"
	"log/slog"
	"os/signal"
	"syscall"

	"github.com/ethereum/go-ethereum/ethclient"
)

func main() {
	cfg := config.MustLoad()

	log := setup.SetupLogger(cfg.Env)

	log.Info("starting application", slog.String("env", cfg.Env))

	connectCtx, cancel := context.WithTimeout(context.Background(), cfg.ClientTimeout)
	defer cancel()

	client, err := ethclient.DialContext(connectCtx, cfg.RPCUrl)
	if err != nil {
		panic(fmt.Errorf("failed to connect to ethereum node: %w", err))
	}

	storage := postgres.New(log, cfg.Database)

	producer := writer.New(cfg.Clients.Kafka.Brokers, cfg.Clients.Kafka.Topic)

	outboxRunner := runner.New(
		log,
		storage,
		producer,
		cfg.Outbox.BatchSize,
		cfg.Outbox.MaxRetries,
		cfg.Outbox.PollInterval,
		cfg.Outbox.BaseDelay,
		cfg.Outbox.MaxDelay,
	)

	donateListener := donate.New(
		client, cfg.ListContracts.DonateContract, log, cfg.PathContracts.DonatePath, storage,
	)
	subscriptionListener := subscription.New(
		client,
		cfg.ListContracts.SubscriptionContract,
		cfg.ListContracts.PlanContract,
		log,
		cfg.PathContracts.SubscriptionPath,
		cfg.PathContracts.PlanPath,
		storage,
	)

	application := app.New(
		log, outboxRunner, donateListener, subscriptionListener, client, producer, storage,
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	application.Run(ctx)

	application.Stop()
}
