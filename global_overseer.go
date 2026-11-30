package rq

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
)

const defaultHealQueuesInterval = 86400 * time.Second

// GlobalOverseer type represents global overseer instance
type GlobalOverseer struct {
	config *GlobalOverseerConfig
	mgr    *Manager
	rdb    redis.UniversalClient
	state  uint32
	ctx    context.Context
	cancel context.CancelFunc
	m      *sync.Mutex
	wg     sync.WaitGroup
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
		state:  overseerStateIdle,
		m:      &sync.Mutex{},
	}, nil
}

// Run method starts global overseer.
func (o *GlobalOverseer) Run() {
	o.m.Lock()
	defer o.m.Unlock()

	if o.state == overseerStateRunning {
		return
	}

	o.ctx, o.cancel = context.WithCancel(context.Background())

	o.wg.Add(1)

	go func() {
		defer o.wg.Done()

		o.healQueues()

		ticker := time.NewTicker(o.config.HealQueuesInterval)

		for {
			select {
			case <-o.ctx.Done():
				ticker.Stop()
				return
			case <-ticker.C:
				o.healQueues()
			}
		}
	}()

	o.state = overseerStateRunning
}

// Stop method stops global overseer correctly.
func (o *GlobalOverseer) Stop() {
	o.m.Lock()

	if o.state == overseerStateIdle ||
		o.state == overseerStateStopping {

		o.m.Unlock()
		return
	}

	o.state = overseerStateStopping
	o.m.Unlock()

	o.cancel()

	o.wg.Wait()

	o.m.Lock()
	o.state = overseerStateIdle
	o.m.Unlock()
}

func (o *GlobalOverseer) healQueues() {
	healedQueues, healedCount, err := o.mgr.HealQueues(o.ctx)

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
