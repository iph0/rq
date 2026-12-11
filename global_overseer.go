package rq

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const defaultHealQueuesInterval = 86400 * time.Second

// GlobalOverseer type represents global overseer instance
type GlobalOverseer struct {
	config  *GlobalOverseerConfig
	mgr     *Manager
	rdb     redis.UniversalClient
	state   int
	ctx     context.Context
	cancel  context.CancelFunc
	stopped chan struct{}
	mx      *sync.Mutex
	wg      sync.WaitGroup
}

// GlobalOverseerConfig type represents global overseer config
type GlobalOverseerConfig struct {
	RedisClient        redis.UniversalClient
	HealQueuesInterval time.Duration
	Alerter            Alerter
}

// NewGlobalOverseer method creates new global overseer instance
func NewGlobalOverseer(config GlobalOverseerConfig) (*GlobalOverseer, error) {
	if config.HealQueuesInterval == 0 {
		config.HealQueuesInterval = defaultHealQueuesInterval
	}

	mgr, err := NewManager(
		ManagerConfig{
			RedisClient: config.RedisClient,
		},
	)

	if err != nil {
		return nil, err
	}

	return &GlobalOverseer{
		config: &config,
		mgr:    mgr,
		rdb:    config.RedisClient,
		mx:     &sync.Mutex{},
	}, nil
}

// Run method starts global overseer.
func (o *GlobalOverseer) Run() {
	o.mx.Lock()
	defer o.mx.Unlock()

	if o.state != overseerStateStopped {
		return
	}

	o.ctx, o.cancel = context.WithCancel(context.Background())
	o.stopped = make(chan struct{})

	o.wg.Go(
		func() {
			o.healQueues(o.ctx)

			ticker := time.NewTicker(o.config.HealQueuesInterval)

			for {
				select {
				case <-o.stopped:
					ticker.Stop()
					return
				case <-ticker.C:
					o.healQueues(o.ctx)
				}
			}
		},
	)

	o.state = overseerStateRunning
}

// Stop method stops global overseer correctly.
func (o *GlobalOverseer) Stop() {
	o.mx.Lock()

	switch o.state {
	case overseerStateStopping, overseerStateStopped:
		o.mx.Unlock()
		return
	}

	o.state = overseerStateStopping

	o.mx.Unlock()

	close(o.stopped)
	done := make(chan struct{})

	go func() {
		o.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(gracefulStopPeriod):
	}

	o.cancel()
	<-done

	o.mx.Lock()
	defer o.mx.Unlock()

	o.state = overseerStateStopped
}

func (o *GlobalOverseer) healQueues(ctx context.Context) {
	healedQueues, healedCount, err := o.mgr.HealQueues(ctx)

	if err != nil {
		o.alert(SeverityError, err.Error())
		return
	}

	if healedCount > 0 {
		for _, healedQueue := range healedQueues {
			o.alert(SeverityInfo, fmt.Sprintf("queue healed: %s", healedQueue))
		}

		o.alert(SeverityInfo, fmt.Sprintf("total healed queues: %d", healedCount))
	}
}

func (o *GlobalOverseer) alert(severity AlertSeverity, msg string) {
	if o.config.Alerter != nil {
		o.config.Alerter.Alert(severity, msg)
	}
}
