package rq

import (
	"sync"
	"time"
)

type buffer[T any] struct {
	config       *bufferConfig[T]
	buf          []T
	stopFlushing chan struct{}
	nbm          *sync.Mutex
	m            *sync.Mutex
	wg           sync.WaitGroup
}

type bufferConfig[T any] struct {
	FlushInterval  time.Duration
	FlushThreshold int
	FlushHandler   flushHandlerFunc[T]
}

type flushHandlerFunc[T any] func([]T)

func newBuffer[T any](config bufferConfig[T]) *buffer[T] {
	b := &buffer[T]{
		config:       &config,
		buf:          make([]T, 0, config.FlushThreshold),
		stopFlushing: make(chan struct{}),
		nbm:          &sync.Mutex{},
		m:            &sync.Mutex{},
	}

	b.run()

	return b
}

func (b *buffer[T]) Append(en T) {
	b.m.Lock()
	defer b.m.Unlock()

	b.buf = append(b.buf, en)

	if len(b.buf) >= b.config.FlushThreshold {
		b.flush()
	}
}

func (b *buffer[T]) Close() {
	close(b.stopFlushing)
	b.wg.Wait()
}

func (b *buffer[T]) run() {
	b.wg.Add(1)

	go func() {
		defer b.wg.Done()

		ticker := time.NewTicker(b.config.FlushInterval)

		for {
			select {
			case <-b.stopFlushing:
				ticker.Stop()
				b.flush()

				return
			case <-ticker.C:
				b.flush()
			}
		}
	}()
}

func (b *buffer[T]) flush() {
	if ok := b.nbm.TryLock(); !ok {
		return
	}

	b.wg.Add(1)

	go func() {
		defer func() {
			b.nbm.Unlock()
			b.wg.Done()
		}()

		for {
			entries := b.fetchBatch(b.config.FlushThreshold)

			if len(entries) == 0 {
				return
			}

			b.config.FlushHandler(entries)
		}
	}()
}

func (b *buffer[T]) fetchBatch(n int) []T {
	b.m.Lock()
	defer b.m.Unlock()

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
