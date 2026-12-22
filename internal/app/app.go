package app

import (
	"context"
	"listener/internal/lib/logger/sl"
	"log/slog"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/core/types"
)

type Listener interface {
	Listen(context.Context, func(types.Log, context.Context)) error
	Handle(types.Log, context.Context)
}

type OutboxRunner interface {
	Run(ctx context.Context) error
}

type Closer interface {
	Close()
}

type App struct {
	log                  *slog.Logger
	outboxRunner         OutboxRunner
	donateListener       Listener
	subscriptionListener Listener
	client               Closer
	producer             Closer
	storage              Closer
	wg                   *sync.WaitGroup
}

func New(
	log *slog.Logger,
	outboxRunner OutboxRunner,
	donateListener Listener,
	subscriptionListener Listener,
	client Closer,
	producer Closer,
	storage Closer,
) *App {
	return &App{
		log:                  log,
		outboxRunner:         outboxRunner,
		donateListener:       donateListener,
		subscriptionListener: subscriptionListener,
		client:               client,
		producer:             producer,
		storage:              storage,
	}
}

func (a *App) Run(ctx context.Context) {
	const op = "app.Listen"

	log := a.log.With(slog.String("op", op))

	a.wg.Add(3)

	go func() {
		defer a.wg.Done()
		a.runListener(ctx, "donate", a.donateListener)
	}()
	go func() {
		defer a.wg.Done()
		a.runListener(ctx, "subscription", a.subscriptionListener)
	}()
	go func() {
		defer a.wg.Done()
		if err := a.outboxRunner.Run(ctx); err != nil {
			log.Error("outbox runner failed", sl.Err(err))
		}
	}()

	log.Info("all listeners started")

	<-ctx.Done()
	a.wg.Wait()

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
	a.producer.Close()
	a.storage.Close()

	a.log.Info("application stopped")
}
