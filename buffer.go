package rq

import (
	"context"
	"sync"
	"time"

	"github.com/iph0/retrier"
)

const defaultRetryInterval = 3 * time.Second

type buffer[T any] struct {
	config  *bufferConfig[T]
	buf     []T
	retr    *retrier.Retrier
	ctx     context.Context
	cancel  context.CancelFunc
	stopped chan struct{}
	nbmx    *sync.Mutex
	mx      *sync.Mutex
	wg      sync.WaitGroup
}

type bufferConfig[T any] struct {
	FlushInterval  time.Duration
	FlushThreshold int
	FlushHandler   flushHandlerFunc[T]
}

type flushHandlerFunc[T any] func(context.Context, []T) error

func newBuffer[T any](config bufferConfig[T]) *buffer[T] {
	retr := retrier.New(
		retrier.Config{
			MaxAttempts: 0,
			RetryPolicy: []time.Duration{defaultRetryInterval},
		},
	)

	ctx, cancel := context.WithCancel(context.Background())

	b := &buffer[T]{
		config:  &config,
		buf:     make([]T, 0, config.FlushThreshold),
		retr:    retr,
		ctx:     ctx,
		cancel:  cancel,
		stopped: make(chan struct{}),
		nbmx:    &sync.Mutex{},
		mx:      &sync.Mutex{},
	}

	b.run()

	return b
}

func (b *buffer[T]) Append(en T) {
	b.mx.Lock()
	defer b.mx.Unlock()

	b.buf = append(b.buf, en)

	if len(b.buf) >= b.config.FlushThreshold {
		b.flush(b.ctx)
	}
}

func (b *buffer[T]) Close() {
	close(b.stopped)
	done := make(chan struct{})

	go func() {
		b.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(gracefulStopPeriod):
	}

	b.cancel()
	<-done
}

func (b *buffer[T]) run() {
	b.wg.Go(
		func() {
			ticker := time.NewTicker(b.config.FlushInterval)

			for {
				select {
				case <-b.stopped:
					ticker.Stop()
					b.flush(b.ctx)

					return
				case <-ticker.C:
					b.flush(b.ctx)
				}
			}
		},
	)
}

func (b *buffer[T]) flush(ctx context.Context) {
	if ok := b.nbmx.TryLock(); !ok {
		return
	}

	b.wg.Go(
		func() {
			defer b.nbmx.Unlock()

			for {
				entries := b.fetchBatch(b.config.FlushThreshold)

				if len(entries) == 0 {
					return
				}

				_ = b.retr.Do(ctx,
					func(ctx context.Context) *retrier.Error {
						err := b.config.FlushHandler(ctx, entries)

						if err != nil {
							return retrier.NewError(err, false)
						}

						return nil
					},
				)
			}
		},
	)
}

func (b *buffer[T]) fetchBatch(n int) []T {
	b.mx.Lock()
	defer b.mx.Unlock()

	bufLen := len(b.buf)

	if bufLen == 0 {
		return nil
	}

	if bufLen < n {
		n = bufLen
	}

	entries := b.buf[:n]
	b.buf = b.buf[n:]

	return entries
}
