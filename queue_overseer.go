package rq

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/iph0/merger"
)

// QueueOverseer type represents queue overseer instance
type QueueOverseer struct {
	config *QueueOverseerConfig
	mgr    *Manager
	rdb    redis.UniversalClient
	state  uint32
	ctx    context.Context
	cancel context.CancelFunc
	m      *sync.Mutex
	wg     sync.WaitGroup
}

// QueueOverseerConfig type represents queue overseer config
type QueueOverseerConfig struct {
	Queue                   string
	Group                   string
	RedisClient             redis.UniversalClient
	IdleConsumerTimeout     time.Duration
	ConsumerGroupMaxAdvance time.Duration
	DeleteConsumersInterval time.Duration
	Alerter                 Alerter
}

var defaultOverseerConfig = QueueOverseerConfig{
	IdleConsumerTimeout:     1800000 * time.Millisecond,
	ConsumerGroupMaxAdvance: 1800000 * time.Millisecond,
	DeleteConsumersInterval: 300000 * time.Millisecond,
}

// NewQueueOverseer method creates new queue overseer instance
func NewQueueOverseer(config QueueOverseerConfig) (*QueueOverseer, error) {
	config = merger.Merge(defaultOverseerConfig, config).(QueueOverseerConfig)

	if config.Queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	if config.Group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if config.RedisClient == nil {
		panic(fmt.Sprintf("%s: redis client is not specified", errPref))
	}

	mgr, err := NewManager(
		ManagerConfig{
			RedisClient: config.RedisClient,
		},
	)

	if err != nil {
		return nil, err
	}

	ctx := context.Background()
	err = mgr.ensureQueue(ctx, config.Group, config.Queue)

	if err != nil {
		return nil, err
	}

	return &QueueOverseer{
		config: &config,
		mgr:    mgr,
		rdb:    config.RedisClient,
		state:  overseerStateIdle,
		m:      &sync.Mutex{},
	}, nil
}

// Run method starts queue overseer.
func (o *QueueOverseer) Run() {
	o.m.Lock()
	defer o.m.Unlock()

	if o.state == overseerStateRunning {
		return
	}

	o.ctx, o.cancel = context.WithCancel(context.Background())

	o.wg.Add(1)

	go func() {
		defer o.wg.Done()

		o.maintain()

		ticker := time.NewTicker(o.config.DeleteConsumersInterval)

		for {
			select {
			case <-o.ctx.Done():
				ticker.Stop()
				return
			case <-ticker.C:
				o.maintain()
			}
		}
	}()

	o.state = overseerStateRunning
}

// Stop method stops queue overseer correctly.
func (o *QueueOverseer) Stop() {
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

func (o *QueueOverseer) maintain() {
	o.deleteConsumers()
	o.conformGroupID()
}

func (o *QueueOverseer) deleteConsumers() {
	delCnt, err := o.mgr.DeleteConsumers(o.ctx, o.config.Group, o.config.Queue,
		o.config.IdleConsumerTimeout)

	if err != nil {
		if err == ErrGroupNotFound || err == ErrQueueNotFound {
			return
		}

		o.alert(SeverityError, err.Error())

		return
	}

	if delCnt > 0 {
		o.alert(SeverityInfo, fmt.Sprintf("%d idle consumers were deleted",
			delCnt))
	}
}

func (o *QueueOverseer) conformGroupID() {
	cnfCnt, err := o.mgr.ConformConsumerGroupID(o.ctx, o.config.Group, o.config.Queue,
		o.config.ConsumerGroupMaxAdvance)

	if err != nil {
		if err == ErrGroupNotFound || err == ErrQueueNotFound {
			return
		}

		o.alert(SeverityError, err.Error())

		return
	}

	if cnfCnt > 0 {
		o.alert(SeverityInfo, fmt.Sprintf("%d consumers groups were conformed",
			cnfCnt))
	}
}

func (o *QueueOverseer) alert(severity AlertSeverity, msg string) {
	if o.config.Alerter != nil {
		o.config.Alerter.Alert(severity, msg)
	}
}
