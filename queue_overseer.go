package rq

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/iph0/merger"
	"github.com/redis/go-redis/v9"
)

// QueueOverseer type represents queue overseer instance
type QueueOverseer struct {
	config  *QueueOverseerConfig
	mgr     *Manager
	rdb     redis.UniversalClient
	state   int
	ctx     context.Context
	cancel  context.CancelFunc
	stopped chan struct{}
	mx      *sync.Mutex
	wg      sync.WaitGroup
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
		state:  overseerStateStopped,
		mx:     &sync.Mutex{},
	}, nil
}

// Run method starts queue overseer.
func (o *QueueOverseer) Run() {
	o.mx.Lock()
	defer o.mx.Unlock()

	if o.state != overseerStateStopped {
		return
	}

	o.ctx, o.cancel = context.WithCancel(context.Background())
	o.stopped = make(chan struct{})

	o.wg.Go(
		func() {
			o.maintain(o.ctx)

			ticker := time.NewTicker(o.config.DeleteConsumersInterval)

			for {
				select {
				case <-o.stopped:
					ticker.Stop()
					return
				case <-ticker.C:
					o.maintain(o.ctx)
				}
			}
		},
	)

	o.state = overseerStateRunning
}

// Stop method stops queue overseer correctly.
func (o *QueueOverseer) Stop() {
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

func (o *QueueOverseer) maintain(ctx context.Context) {
	o.deleteConsumers(ctx)
	o.conformGroupID(ctx)
}

func (o *QueueOverseer) deleteConsumers(ctx context.Context) {
	delCnt, err := o.mgr.DeleteConsumers(ctx, o.config.Group, o.config.Queue,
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

func (o *QueueOverseer) conformGroupID(ctx context.Context) {
	cnfCnt, err := o.mgr.ConformConsumerGroupID(ctx, o.config.Group, o.config.Queue,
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
