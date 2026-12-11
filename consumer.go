package rq

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/iph0/merger"
	"github.com/redis/go-redis/v9"
)

// Consumer type represents consumer instance
type Consumer struct {
	name       string
	config     *ConsumerConfig
	mgr        *Manager
	rdb        redis.UniversalClient
	streamPref string
	msgs       chan Delivery
	ackBuf     *buffer[string]
	nackBuf    *buffer[any]
	state      int
	ctx        context.Context
	cancel     context.CancelFunc
	stopped    chan struct{}
	stopCtx    context.Context
	mx         *sync.Mutex
	wg         sync.WaitGroup
}

// ConsumerConfig type represents consumer config
type ConsumerConfig struct {
	Queue                    string
	Group                    string
	Tag                      string
	RedisClient              redis.UniversalClient
	PrefetchCount            int
	ReadBlock                time.Duration
	AckBufferFlushThreshold  int
	AckBufferFlushInterval   time.Duration
	NackBufferFlushThreshold int
	NackBufferFlushInterval  time.Duration
	ClaimInterval            time.Duration
	AckTimeout               time.Duration
	MaxDeliveryCount         int64
	Alerter                  Alerter
	DeferredCheckInterval    time.Duration
	DeferredFrameSize        int64
	GracefulStopPeriod       time.Duration
}

// Delivery type represents incoming message instance.
type Delivery struct {
	baseMessage
	DeliveryCount int64     `json:"delivery_count"`
	DeliveryTime  time.Time `json:"delivery_time"`
	consumer      *Consumer
}

type nack struct {
	ID            string `json:"id"`
	DeliveryCount int64  `json:"delivery_count"`
}

var defaultConsumerConfig = ConsumerConfig{
	PrefetchCount:            1000,
	ReadBlock:                time.Second,
	AckBufferFlushThreshold:  1000,
	AckBufferFlushInterval:   3 * time.Second,
	NackBufferFlushThreshold: 100,
	NackBufferFlushInterval:  3 * time.Second,
	ClaimInterval:            10 * time.Second,
	MaxDeliveryCount:         20,
	AckTimeout:               600 * time.Second,
	DeferredCheckInterval:    5 * time.Second,
	DeferredFrameSize:        100,
	GracefulStopPeriod:       3 * time.Second,
}

// NewConsumer method creates new consumer instance
func NewConsumer(config ConsumerConfig) (*Consumer, error) {
	config = merger.Merge(defaultConsumerConfig, config).(ConsumerConfig)

	if config.Queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	if config.Group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if config.Tag == "" {
		panic(fmt.Sprintf("%s: consumer tag is not specified", errPref))
	}

	if config.RedisClient == nil {
		panic(fmt.Sprintf("%s: redis client is not specified", errPref))
	}

	name, err := uuid.NewRandom()

	if err != nil {
		return nil, fmt.Errorf("%s: consumer name generating error: %s",
			errPref, err)
	}

	mgr, err := NewManager(
		ManagerConfig{
			RedisClient: config.RedisClient,
		},
	)

	if err != nil {
		return nil, err
	}

	c := &Consumer{
		name:       fmt.Sprintf("%s.%s", config.Tag, name),
		config:     &config,
		mgr:        mgr,
		rdb:        config.RedisClient,
		streamPref: getStreamPref(config.Group, config.Queue),
		state:      consumerStateStopped,
		mx:         &sync.Mutex{},
	}

	c.ackBuf = newBuffer(
		bufferConfig[string]{
			FlushInterval:  c.config.AckBufferFlushInterval,
			FlushThreshold: c.config.AckBufferFlushThreshold,
			FlushHandler:   c.flushAcks(),
		},
	)

	c.nackBuf = newBuffer(
		bufferConfig[any]{
			FlushInterval:  c.config.NackBufferFlushInterval,
			FlushThreshold: c.config.NackBufferFlushThreshold,
			FlushHandler:   c.flushNacks(),
		},
	)

	return c, nil
}

// Name method returns consumer name.
func (c *Consumer) Name() string {
	return c.name
}

// Consume method starts delivering queued messages
func (c *Consumer) Consume() <-chan Delivery {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.state == consumerStateClosing ||
		c.state == consumerStateClosed {

		panic(fmt.Sprintf("%s: can't consume on closed consumer", errPref))
	}

	if c.state == consumerStateConsuming ||
		c.state == consumerStateStopping {

		return c.msgs
	}

	c.msgs = make(chan Delivery, c.config.PrefetchCount)
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.stopped = make(chan struct{})

	c.state = consumerStateConsuming

	c.run()

	return c.msgs
}

// Stop method stops reading new messages from the queue.
func (c *Consumer) Stop() {
	c.mx.Lock()

	if c.state != consumerStateConsuming {
		c.mx.Unlock()
		return
	}

	stopCtx, cancel := context.WithTimeout(context.Background(),
		c.config.GracefulStopPeriod)

	c.stopCtx = stopCtx
	c.state = consumerStateStopping

	c.mx.Unlock()

	close(c.stopped)
	done := make(chan struct{})

	go func() {
		c.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-c.stopCtx.Done():
	}

	c.cancel()
	cancel()
	<-done

	close(c.msgs)

	c.mx.Lock()
	defer c.mx.Unlock()

	c.state = consumerStateStopped
}

// Close method performs correct closure of the consumer.
func (c *Consumer) Close() {
	c.Stop()

	if len(c.msgs) > 0 {
		for msg := range c.msgs {
			err := msg.Nack()

			if err != nil {
				c.alert(SeverityWarn, err.Error())
			}
		}
	}

	c.mx.Lock()

	if c.state == consumerStateClosing ||
		c.state == consumerStateClosed {

		c.mx.Unlock()
		return
	}

	c.state = consumerStateClosing

	c.mx.Unlock()

	c.ackBuf.Close()
	c.nackBuf.Close()

	c.mx.Lock()
	defer c.mx.Unlock()

	c.state = consumerStateClosed
}

func (c *Consumer) run() {
	c.wg.Go(
		func() {
			c.runReader(c.ctx)
		},
	)

	c.wg.Go(
		func() {
			c.runClaimer(c.ctx)
		},
	)

	c.wg.Go(
		func() {
			c.runDeferredMsgsProcessing(c.ctx)
		},
	)
}

func (c *Consumer) runReader(ctx context.Context) {
	for {
		select {
		case <-c.stopped:
			return
		default:
			msgBatches, err := c.rdb.XReadGroup(ctx,
				&redis.XReadGroupArgs{
					Group:    consumerGroup,
					Consumer: c.name,
					Streams:  []string{getStreamKey(c.streamPref), ">"},
					Count:    int64(c.config.PrefetchCount),
					Block:    c.config.ReadBlock,
				},
			).Result()

			if err != nil {
				if err != redis.Nil {
					if strings.HasPrefix(err.Error(), "NOGROUP ") {
						mgrErr := c.mgr.ensureQueue(ctx, c.config.Group, c.config.Queue)

						if mgrErr != nil {
							c.alert(SeverityError, mgrErr.Error())
						}
					} else {
						c.alert(SeverityError, err.Error())
					}
				}

				continue
			}

			if len(msgBatches) > 0 {
				msgBatch := msgBatches[0]
				var stopping bool
				var shouldNack bool

				for _, msgRaw := range msgBatch.Messages {
					msg, err := c.newDelivery(msgRaw, 1)

					if err != nil {
						c.alert(SeverityWarn, err.Error())
						continue
					}

					if !stopping {
						select {
						case <-c.stopped:
						case c.msgs <- msg:
							continue
						}

						stopping = true
					}

					if shouldNack {
						msg.Nack()
						continue
					}

					select {
					case <-c.stopCtx.Done():
						msg.Nack()
						shouldNack = true
					case c.msgs <- msg:
					}
				}
			}
		}
	}
}

func (c *Consumer) runClaimer(ctx context.Context) {
	nacksSetKey := fmt.Sprintf("%s.nacks", c.streamPref)

	ticker := time.NewTicker(c.config.ClaimInterval)

	for {
		select {
		case <-c.stopped:
			ticker.Stop()
			return
		case <-ticker.C:
			var toDel []string
			unackedIdx := make(map[string]int64)

			// Get nacked message IDs.

			var toClaimNacked []string
			nacks, err := c.rdb.SPopN(ctx, nacksSetKey, int64(c.config.PrefetchCount)).Result()

			if err != nil {
				c.alert(SeverityError, err.Error())
			} else {
				for _, nackStr := range nacks {
					var nck nack
					err := json.Unmarshal([]byte(nackStr), &nck)

					if err != nil {
						c.alert(SeverityError, err.Error())
						continue
					}

					if nck.DeliveryCount < c.config.MaxDeliveryCount {
						toClaimNacked = append(toClaimNacked, nck.ID)
					} else {
						toDel = append(toDel, nck.ID)
					}

					unackedIdx[nck.ID] = nck.DeliveryCount
				}
			}

			// Get idle message IDs.

			var toClaimIdle []string

			pendingList, err := c.rdb.XPendingExt(ctx,
				&redis.XPendingExtArgs{
					Stream: getStreamKey(c.streamPref),
					Group:  consumerGroup,
					Idle:   c.config.AckTimeout + c.config.AckBufferFlushInterval,
					Start:  "-",
					End:    "+",
					Count:  int64(c.config.PrefetchCount),
				},
			).Result()

			if err != nil {
				if strings.HasPrefix(err.Error(), "NOGROUP ") {
					mgrErr := c.mgr.ensureQueue(ctx, c.config.Group, c.config.Queue)

					if mgrErr != nil {
						c.alert(SeverityError, mgrErr.Error())
					}
				} else {
					c.alert(SeverityError, err.Error())
				}
			} else {
				for _, en := range pendingList {
					if _, ok := unackedIdx[en.ID]; ok {
						continue
					}

					unackedIdx[en.ID] = en.RetryCount

					if en.RetryCount < c.config.MaxDeliveryCount {
						toClaimIdle = append(toClaimIdle, en.ID)
					} else {
						toDel = append(toDel, en.ID)
					}
				}
			}

			// Delete messages that have delivery count exceeded

			toDelCount := len(toDel)

			if toDelCount > 0 {
				args := make([]any, len(toDel)+1)
				args[0] = consumerGroup

				for i, id := range toDel {
					args[i+1] = id
				}

				_, err := luaScripts["Ack"].Run(ctx, c.rdb, []string{c.streamPref},
					args...).Result()

				if err != nil {
					err := fmt.Errorf("ack failed: %w", err)
					c.alert(SeverityError, err.Error())
				} else {
					c.alert(SeverityWarn, fmt.Sprintf("delivery count exceeded for %d"+
						" messages", toDelCount))
				}
			}

			var msgsRaw []redis.XMessage

			// Claim nacked messages.
			if len(toClaimNacked) > 0 {
				msgsNacked, err := c.rdb.XClaim(ctx,
					&redis.XClaimArgs{
						Stream:   getStreamKey(c.streamPref),
						Group:    consumerGroup,
						Consumer: c.name,
						Messages: toClaimNacked,
					},
				).Result()

				if err != nil {
					if strings.HasPrefix(err.Error(), "NOGROUP ") {
						mgrErr := c.mgr.ensureQueue(ctx, c.config.Group, c.config.Queue)

						if mgrErr != nil {
							c.alert(SeverityError, mgrErr.Error())
						}
					} else {
						c.alert(SeverityError, err.Error())
					}
				} else {
					msgsRaw = append(msgsRaw, msgsNacked...)
				}
			}

			// Claim idle messages.
			if len(toClaimIdle) > 0 {
				msgsIdle, err := c.rdb.XClaim(ctx,
					&redis.XClaimArgs{
						Stream:   getStreamKey(c.streamPref),
						Group:    consumerGroup,
						Consumer: c.name,
						MinIdle:  c.config.AckTimeout + c.config.AckBufferFlushInterval,
						Messages: toClaimIdle,
					},
				).Result()

				if err != nil {
					if strings.HasPrefix(err.Error(), "NOGROUP ") {
						mgrErr := c.mgr.ensureQueue(ctx, c.config.Group, c.config.Queue)

						if mgrErr != nil {
							c.alert(SeverityError, mgrErr.Error())
						}
					} else {
						c.alert(SeverityError, err.Error())
					}
				} else {
					msgsRaw = append(msgsRaw, msgsIdle...)
				}
			}

			// Redeliver messages.

			msgsCount := len(msgsRaw)

			if msgsCount == 0 {
				continue
			}

			var stopping bool
			var shouldNack bool

			for _, msgRaw := range msgsRaw {
				dlCnt := unackedIdx[msgRaw.ID]
				msg, err := c.newDelivery(msgRaw, dlCnt+1)

				if err != nil {
					c.alert(SeverityWarn, err.Error())
					msgsCount--

					continue
				}

				if !stopping {
					select {
					case <-c.stopped:
					case c.msgs <- msg:
						continue
					}

					stopping = true
				}

				if shouldNack {
					msg.Nack()
					continue
				}

				select {
				case <-c.stopCtx.Done():
					msg.Nack()
					shouldNack = true
				case c.msgs <- msg:
				}
			}

			c.alert(SeverityInfo, fmt.Sprintf("%d messages redelivered", msgsCount))
		}
	}
}

func (c *Consumer) runDeferredMsgsProcessing(ctx context.Context) {
	ticker := time.NewTicker(c.config.DeferredCheckInterval)
	defer ticker.Stop()

Main:
	for {
		select {
		case <-c.stopped:
			return
		case <-ticker.C:
			for {
				res, err := luaScripts["ProcessDeferredMessages"].Run(
					ctx, c.rdb, []string{c.streamPref}, time.Now().Unix(),
					c.config.DeferredFrameSize).Result()

				if err != nil {
					c.alert(SeverityError, err.Error())
					continue Main
				}

				enqCount, ok := res.(int64)

				if !ok {
					c.alert(SeverityError, fmt.Sprintf("ProcessDeferredMessages():"+
						" returned value has unexpected type: %T", res))
					continue Main
				}

				if enqCount == 0 {
					continue Main // wait for next tick
				}

				c.alert(SeverityInfo, fmt.Sprintf("%d deferred messages enqueued",
					enqCount))

				select {
				case <-c.stopped:
					return
				default:
				}
			}
		}
	}
}

func (c *Consumer) newDelivery(msgRaw redis.XMessage, dlCnt int64) (Delivery, error) {
	bmsg, err := newBaseMessage(msgRaw)

	if err != nil {
		return Delivery{}, err
	}

	return Delivery{
		baseMessage:   bmsg,
		DeliveryCount: dlCnt,
		DeliveryTime:  time.Now().UTC(),
		consumer:      c,
	}, nil
}

func (c *Consumer) flushAcks() flushHandlerFunc[string] {
	return func(ctx context.Context, ids []string) error {
		args := make([]any, len(ids)+1)
		args[0] = consumerGroup

		for i, id := range ids {
			args[i+1] = id
		}

		_, err := luaScripts["Ack"].Run(ctx, c.rdb, []string{c.streamPref},
			args...).Result()

		if err != nil {
			err := fmt.Errorf("ack failed: %w", err)
			c.alert(SeverityError, err.Error())

			return err
		}

		return nil
	}
}

func (c *Consumer) flushNacks() flushHandlerFunc[any] {
	return func(ctx context.Context, nacks []any) error {
		nacksSetKey := fmt.Sprintf("%s.nacks", c.streamPref)
		_, err := c.rdb.SAdd(ctx, nacksSetKey, nacks...).Result()

		if err != nil {
			err := fmt.Errorf("nack failed: %w", err)
			c.alert(SeverityError, err.Error())

			return err
		}

		return nil
	}
}

func (c *Consumer) alert(severity AlertSeverity, msg string) {
	if c.config.Alerter != nil {
		c.config.Alerter.Alert(severity, msg)
	}
}

// Ack method asynchronously acknowledges the message.
func (d *Delivery) Ack() error {
	c := d.consumer
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.state == consumerStateClosing ||
		c.state == consumerStateClosed {

		panic(fmt.Sprintf("%s: can't ack on closed consumer", errPref))
	}

	now := time.Now().UTC()

	if now.Sub(d.DeliveryTime) > c.config.AckTimeout {
		return fmt.Errorf("ack timeout exceeded [%s]", d.ID)
	}

	c.ackBuf.Append(d.ID)

	return nil
}

// Nack method asynchronously declines the message.
func (d *Delivery) Nack() error {
	c := d.consumer
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.state == consumerStateClosing ||
		c.state == consumerStateClosed {

		panic(fmt.Sprintf("%s: can't nack on closed consumer", errPref))
	}

	now := time.Now().UTC()

	if now.Sub(d.DeliveryTime) > c.config.AckTimeout {
		return fmt.Errorf("nack timeout exceeded [%s]", d.ID)
	}

	nackObj := nack{
		ID:            d.ID,
		DeliveryCount: d.DeliveryCount,
	}

	nackStr, err := json.Marshal(nackObj)

	if err != nil {
		return fmt.Errorf("failed to marshal nack: %w", err)
	}

	c.nackBuf.Append(nackStr)

	return nil
}
