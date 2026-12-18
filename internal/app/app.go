package app

import (
	"context"
	"fmt"
	"listener/internal/clients/writer"
	"listener/internal/config"
	"listener/internal/listener/donate"
	"listener/internal/listener/subscription"
	"log/slog"
	"time"

	"listener/internal/storage/postgres"

	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
)

type Listener interface {
	Listen(context.Context, func(types.Log, context.Context)) error
	Handle(types.Log, context.Context)
}

type App struct {
	client               *ethclient.Client
	donateListener       *donate.DonateListener
	subscriptionListener *subscription.SubscriptionListener
	writer               *writer.ProducerKafka
	storage              *postgres.Storage
	log                  *slog.Logger
}

func New(log *slog.Logger, cfg *config.Config) (*App, error) {
	connectCtx, cancel := context.WithTimeout(context.Background(), cfg.ClientTimeout)
	defer cancel()

	client, err := ethclient.DialContext(connectCtx, cfg.RPCUrl)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to ethereum node: %w", err)
	}

	storage := postgres.New(log, cfg.Database)

	producer := writer.New(cfg.Clients.Kafka.Brokers, cfg.Clients.Kafka.Topic)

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
		producer,
	)

	return &App{
		client:               client,
		donateListener:       donateListener,
		subscriptionListener: subscriptionListener,
		writer:               producer,
		storage:              storage,
		log:                  log,
	}, nil
}

func (a *App) Listen(ctx context.Context) {
	const op = "app.Listen"

	log := a.log.With(slog.String("op", op))

	go a.runListener(ctx, "donate", a.donateListener)
	go a.runListener(ctx, "subscription", a.subscriptionListener)

	log.Info("all listeners started")

	<-ctx.Done()

	log.Info("listeners stopped")
}

func (a *App) runListener(ctx context.Context, name string, listener Listener) {
	for {
		err := listener.Listen(ctx, listener.Handle)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			default:
				a.log.Error(
					"listener failed, reconnecting", slog.String("listener", name), slog.Any("error", err),
				)
				time.Sleep(5 * time.Second)
			}
		}
	}
}

func (a *App) Stop() {
	a.client.Close()
	a.writer.Close()
	a.storage.Close()

	a.log.Info("application stopped")
}
