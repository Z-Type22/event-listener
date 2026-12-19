package backoff

import (
	"context"
	"math/rand"
	"time"
)

type Backoff struct {
	baseDelay time.Duration
	maxDelay  time.Duration
}

func New(baseDelay time.Duration, maxDelay time.Duration) *Backoff {
	return &Backoff{
		baseDelay: baseDelay,
		maxDelay:  maxDelay,
	}
}

func (b *Backoff) GetBackoff(attempt int) time.Duration {
	if attempt <= 0 {
		return 0
	}

	delay := b.baseDelay

	for i := 1; i < attempt; i++ {
		if delay >= b.maxDelay/2 {
			delay = b.maxDelay
			break
		}

		delay *= 2
	}

	if delay > b.maxDelay {
		delay = b.maxDelay
	}

	if delay <= 0 {
		return 0
	}

	return time.Duration(rand.Int63n(int64(delay) + 1))
}

func (b *Backoff) Sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
