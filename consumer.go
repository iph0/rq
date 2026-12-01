package rq

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	"git.aqq.me/go/idgen"
	"git.aqq.me/go/retrier"
	"github.com/iph0/merger"
	"github.com/redis/go-redis/v9"
)

const defaultRetryInterval = 3 * time.Second

// Consumer type represents consumer instance
type Consumer struct {
	name                       string
	config                     *ConsumerConfig
	mgr                        *Manager
	rdb                        redis.UniversalClient
	ackRetrier                 *retrier.Retrier
	nackRetrier                *retrier.Retrier
	streamPref                 string
	msgs                       chan Delivery
	prefetchBufs               []chan Delivery
	ackBufs                    []*buffer[string]
	nackBufs                   []*buffer[nack]
	stopReading                chan struct{}
	stopDeferredMsgsProcessing chan struct{}
	ctx                        context.Context
	state                      uint32
	m                          *sync.Mutex
	rwg                        sync.WaitGroup
	cwg                        sync.WaitGroup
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
	ReadBlock:                1000 * time.Millisecond,
	AckBufferFlushThreshold:  1000,
	AckBufferFlushInterval:   3000 * time.Millisecond,
	NackBufferFlushThreshold: 100,
	NackBufferFlushInterval:  3000 * time.Millisecond,
	ClaimInterval:            10000 * time.Millisecond,
	MaxDeliveryCount:         20,
	AckTimeout:               600000 * time.Millisecond,
	DeferredCheckInterval:    5000 * time.Millisecond,
	DeferredFrameSize:        100,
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

	name, err := idgen.New()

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

	ctx := context.Background()
	err = mgr.ensureQueue(ctx, config.Group, config.Queue)

	if err != nil {
		return nil, err
	}

	ackRetr := retrier.New(
		retrier.Config{
			MaxAttempts: 0,
			RetryPolicy: []time.Duration{defaultRetryInterval},
		},
	)

	nackRetr := retrier.New(
		retrier.Config{
			MaxAttempts: 5,
			RetryPolicy: []time.Duration{defaultRetryInterval},
		},
	)

	c := &Consumer{
		name:         fmt.Sprintf("%s.%s", config.Tag, name),
		config:       &config,
		mgr:          mgr,
		rdb:          config.RedisClient,
		ackRetrier:   ackRetr,
		nackRetrier:  nackRetr,
		streamPref:   getStreamPref(config.Group, config.Queue),
		prefetchBufs: make([]chan Delivery, priorityCount),
		state:        consumerStateIdle,
		m:            &sync.Mutex{},
	}

	c.initBuffers()

	return c, nil
}

// Name method returns consumer name.
func (c *Consumer) Name() string {
	return c.name
}

// Consume method starts delivering queued messages
func (c *Consumer) Consume(ctx context.Context) <-chan Delivery {
	c.m.Lock()
	defer c.m.Unlock()

	if c.state == consumerStateClosing ||
		c.state == consumerStateClosed {

		panic(fmt.Sprintf("%s: can't consume on closed consumer", errPref))
	}

	if c.state == consumerStateConsuming ||
		c.state == consumerStateCancelling {

		return c.msgs
	}

	bufSize := c.config.PrefetchCount * priorityCount
	c.msgs = make(chan Delivery, bufSize)
	c.stopReading = make(chan struct{})
	c.stopDeferredMsgsProcessing = make(chan struct{})

	c.ctx = ctx
	c.state = consumerStateConsuming

	c.run()

	return c.msgs
}

// Cancel method stops reading new messages from the queue.
func (c *Consumer) Cancel() {
	c.m.Lock()

	if c.state != consumerStateConsuming {
		c.m.Unlock()
		return
	}

	c.state = consumerStateCancelling
	c.m.Unlock()

	close(c.stopReading)
	c.rwg.Wait()

	for pr := 0; pr < priorityCount; pr++ {
		close(c.prefetchBufs[pr])
	}

	close(c.stopDeferredMsgsProcessing)

	c.cwg.Wait()

	close(c.msgs)

	c.m.Lock()
	c.state = consumerStateIdle
	c.m.Unlock()
}

// Close method performs correct closure of the consumer.
func (c *Consumer) Close() {
	c.Cancel()

	if c.msgs != nil {
		for msg := range c.msgs {
			msg.Nack()
		}
	}

	c.m.Lock()

	if c.state == consumerStateClosing ||
		c.state == consumerStateClosed {

		c.m.Unlock()
		return
	}

	c.state = consumerStateClosing
	c.m.Unlock()

	for pr := 0; pr < priorityCount; pr++ {
		c.ackBufs[pr].Close()
		c.nackBufs[pr].Close()
	}

	c.ackRetrier.Stop()
	c.nackRetrier.Stop()

	c.m.Lock()
	c.state = consumerStateClosed
	c.m.Unlock()
}

func (c *Consumer) initBuffers() {
	ackBufs := make([]*buffer[string], priorityCount)
	nackBufs := make([]*buffer[nack], priorityCount)

	for pr := 0; pr < priorityCount; pr++ {
		ackBufs[pr] = newBuffer(
			bufferConfig[string]{
				FlushInterval:  c.config.AckBufferFlushInterval,
				FlushThreshold: c.config.AckBufferFlushThreshold,
				FlushHandler:   c.flushAcks(pr),
			},
		)

		nackBufs[pr] = newBuffer(
			bufferConfig[nack]{
				FlushInterval:  c.config.NackBufferFlushInterval,
				FlushThreshold: c.config.NackBufferFlushThreshold,
				FlushHandler:   c.flushNacks(pr),
			},
		)
	}

	c.ackBufs = ackBufs
	c.nackBufs = nackBufs
}

func (c *Consumer) run() {
	for pr := 0; pr < priorityCount; pr++ {
		c.prefetchBufs[pr] = make(chan Delivery, c.config.PrefetchCount)
	}

	c.rwg.Add(1)

	go func() {
		defer c.rwg.Done()
		c.runReader()
	}()

	for pr := 0; pr < priorityCount; pr++ {
		c.rwg.Add(1)

		go func(pr int) {
			defer c.rwg.Done()
			c.runClaimer(pr)
		}(pr)
	}

	c.cwg.Add(2)

	go func() {
		defer c.cwg.Done()
		c.runBalancer()
	}()

	go func() {
		defer c.cwg.Done()
		c.runDeferredMsgsProcessing()
	}()
}

func (c *Consumer) runReader() {
	streamsToRead := make(chan string, priorityCount)
	prefetchBufs := make(map[string]chan Delivery)

	for pr := 0; pr < priorityCount; pr++ {
		stream := fmt.Sprintf("%s.%d", c.streamPref, pr)
		prefetchBufs[stream] = c.prefetchBufs[pr]
		streamsToRead <- stream
	}

	streamIdx := make(map[string]struct{})

	for {
		select {
		case <-c.stopReading:
			return
		case <-c.ctx.Done():
			return
		case stream := <-streamsToRead:
			streamIdx[stream] = struct{}{}
			streamsLen := len(streamsToRead)

			for i := 0; i < streamsLen; i++ {
				stream := <-streamsToRead
				streamIdx[stream] = struct{}{}
			}

			var readArgs []string

			for stream := range streamIdx {
				readArgs = append(readArgs, stream)
			}

			for i := 0; i < streamsLen+1; i++ {
				readArgs = append(readArgs, ">")
			}

			msgBatches, err := c.rdb.XReadGroup(c.ctx,
				&redis.XReadGroupArgs{
					Group:    consumerGroup,
					Consumer: c.name,
					Streams:  readArgs,
					Count:    int64(c.config.PrefetchCount),
					Block:    c.config.ReadBlock,
				},
			).Result()

			if err != nil {
				if err != redis.Nil {
					if strings.HasPrefix(err.Error(), "NOGROUP ") {
						mgrErr := c.mgr.ensureQueue(c.ctx, c.config.Group, c.config.Queue)

						if mgrErr != nil {
							c.alert(SeverityError, mgrErr.Error())
						}
					} else {
						c.alert(SeverityError, err.Error())
					}
				}

				for stream := range streamIdx {
					delete(streamIdx, stream)
					streamsToRead <- stream
				}

				continue
			}

			for _, msgBatch := range msgBatches {
				delete(streamIdx, msgBatch.Stream)

				c.rwg.Add(1)

				go func(msgBatch redis.XStream) {
					defer c.rwg.Done()

					for _, msgRaw := range msgBatch.Messages {
						msg, err := c.newDelivery(msgRaw, 1)

						if err != nil {
							c.alert(SeverityWarn, err.Error())
							continue
						}

						prefetchBufs[msgBatch.Stream] <- msg
					}

					streamsToRead <- msgBatch.Stream
				}(msgBatch)
			}

			for stream := range streamIdx {
				delete(streamIdx, stream)
				streamsToRead <- stream
			}
		}
	}
}

func (c *Consumer) runClaimer(pr int) {
	stream := fmt.Sprintf("%s.%d", c.streamPref, pr)
	nacksSetKey := fmt.Sprintf("%s.nacks", stream)

	ticker := time.NewTicker(c.config.ClaimInterval)

	for {
		select {
		case <-c.stopReading:
			ticker.Stop()
			return
		case <-c.ctx.Done():
			ticker.Stop()
			return
		case <-ticker.C:
			var toDel []string
			unackedIdx := make(map[string]int64)

			// Get nacked message IDs.

			var toClaimNacked []string
			nacks, err := c.rdb.SPopN(c.ctx, nacksSetKey, int64(c.config.PrefetchCount)).Result()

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

			pendingList, err := c.rdb.XPendingExt(c.ctx,
				&redis.XPendingExtArgs{
					Stream: stream,
					Group:  consumerGroup,
					Idle:   c.config.AckTimeout + c.config.AckBufferFlushInterval,
					Start:  "-",
					End:    "+",
					Count:  int64(c.config.PrefetchCount),
				},
			).Result()

			if err != nil {
				if strings.HasPrefix(err.Error(), "NOGROUP ") {
					mgrErr := c.mgr.ensureQueue(c.ctx, c.config.Group, c.config.Queue)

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
				pipe := c.rdb.Pipeline()
				pipe.XAck(c.ctx, stream, consumerGroup, toDel...)
				pipe.XDel(c.ctx, stream, toDel...)
				_, err := pipe.Exec(c.ctx)

				if err != nil {
					c.alert(SeverityError, err.Error())
				} else {
					c.alert(SeverityWarn, fmt.Sprintf("delivery count exceeded for %d"+
						" messages", toDelCount))
				}
			}

			var msgsRaw []redis.XMessage

			// Claim nacked messages.
			if len(toClaimNacked) > 0 {
				msgsNacked, err := c.rdb.XClaim(c.ctx,
					&redis.XClaimArgs{
						Stream:   stream,
						Group:    consumerGroup,
						Consumer: c.name,
						Messages: toClaimNacked,
					},
				).Result()

				if err != nil {
					if strings.HasPrefix(err.Error(), "NOGROUP ") {
						mgrErr := c.mgr.ensureQueue(c.ctx, c.config.Group, c.config.Queue)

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
				msgsIdle, err := c.rdb.XClaim(c.ctx,
					&redis.XClaimArgs{
						Stream:   stream,
						Group:    consumerGroup,
						Consumer: c.name,
						MinIdle:  c.config.AckTimeout + c.config.AckBufferFlushInterval,
						Messages: toClaimIdle,
					},
				).Result()

				if err != nil {
					if strings.HasPrefix(err.Error(), "NOGROUP ") {
						mgrErr := c.mgr.ensureQueue(c.ctx, c.config.Group, c.config.Queue)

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

			for _, msgRaw := range msgsRaw {
				dlCnt := unackedIdx[msgRaw.ID]
				msg, err := c.newDelivery(msgRaw, dlCnt+1)

				if err != nil {
					c.alert(SeverityWarn, err.Error())
					msgsCount--

					continue
				}

				c.prefetchBufs[pr] <- msg
			}

			c.alert(SeverityInfo, fmt.Sprintf("%d messages redelivered", msgsCount))
		}
	}
}

func (c *Consumer) runBalancer() {
	limits := make([]int, 0, priorityCount)

	for _, ratio := range priorityRatios {
		limit := int(ratio * balancerBaseLimit)

		if limit < 1 {
			limit = 1
		}

		limits = append(limits, limit)
	}

	cases := make([]reflect.SelectCase, priorityCount+1)

	for pr := 0; pr < priorityCount; pr++ {
		cases[pr] = reflect.SelectCase{
			Dir:  reflect.SelectRecv,
			Chan: reflect.ValueOf(c.prefetchBufs[pr]),
		}
	}

	cases[priorityCount] = reflect.SelectCase{
		Dir:  reflect.SelectRecv,
		Chan: reflect.ValueOf(c.ctx.Done()),
	}

	closedCnt := 0

	for {
		if closedCnt >= priorityCount {
			return
		}

		wait := true

		for pr := 0; pr < priorityCount; pr++ {
			if c.prefetchBufs[pr] == nil { // channel already closed
				continue
			}

			toReadCnt := limits[pr]

		Read:
			for toReadCnt > 0 {
				select {
				case <-c.ctx.Done():
					return
				case msg, ok := <-c.prefetchBufs[pr]:
					if !ok {
						closedCnt++
						c.prefetchBufs[pr] = nil

						break Read
					}

					toReadCnt--

					if wait {
						wait = false
					}

					c.msgs <- msg
				default:
					break Read
				}
			}
		}

		if !wait {
			continue
		}

		pr, msgRefl, ok := reflect.Select(cases)

		if pr == priorityCount { // c.ctx.Done()
			return
		}

		if !ok {
			closedCnt++
			c.prefetchBufs[pr] = nil

			continue
		}

		msg := msgRefl.Interface().(Delivery)
		c.msgs <- msg
	}
}

func (c *Consumer) runDeferredMsgsProcessing() {
	ticker := time.NewTicker(c.config.DeferredCheckInterval)
	defer ticker.Stop()

Main:
	for {
		select {
		case <-c.stopDeferredMsgsProcessing:
			return
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			for {
				res, err := luaScripts["ProcessDeferredMessages"].Run(
					c.ctx, c.rdb, []string{c.streamPref}, time.Now().Unix(),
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
				case <-c.stopDeferredMsgsProcessing:
					return
				case <-c.ctx.Done():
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

func (c *Consumer) flushAcks(pr int) flushHandlerFunc[string] {
	return func(ids []string) {
		stream := fmt.Sprintf("%s.%d", c.streamPref, pr)
		ctx := context.Background()

		_ = c.ackRetrier.Do(
			func() *retrier.Error {
				pipe := c.rdb.Pipeline()
				pipe.XAck(ctx, stream, consumerGroup, ids...)
				pipe.XDel(ctx, stream, ids...)
				_, err := pipe.Exec(ctx)

				if err != nil {
					err := fmt.Errorf("ack-buffer[%d] flush failed: %w", pr, err)
					c.alert(SeverityError, err.Error())

					return retrier.NewError(err, false)
				}

				return nil
			},
		)
	}
}

func (c *Consumer) flushNacks(pr int) flushHandlerFunc[nack] {
	return func(entries []nack) {
		stream := fmt.Sprintf("%s.%d", c.streamPref, pr)
		nacksSetKey := fmt.Sprintf("%s.nacks", stream)
		members := make([]any, 0, len(entries))

		for _, en := range entries {
			nackJSON, err := json.Marshal(en)

			if err != nil {
				c.alert(SeverityError, err.Error())
				continue
			}

			members = append(members, string(nackJSON))
		}

		ctx := context.Background()

		_ = c.nackRetrier.Do(
			func() *retrier.Error {
				_, err := c.rdb.SAdd(ctx, nacksSetKey, members...).Result()

				if err != nil {
					err := fmt.Errorf("nack-buffer[%d] flush failed: %w", pr, err)
					c.alert(SeverityError, err.Error())

					return retrier.NewError(err, false)
				}

				return nil
			},
		)
	}
}

func (c *Consumer) alert(severity AlertSeverity, msg string) {
	if c.config.Alerter != nil {
		c.config.Alerter.Alert(severity, msg)
	}
}

// Ack method acknowledges the message.
func (d *Delivery) Ack() {
	c := d.consumer
	c.m.Lock()
	defer c.m.Unlock()

	if c.state == consumerStateClosing ||
		c.state == consumerStateClosed {

		panic(fmt.Sprintf("%s: can't ack on closed consumer", errPref))
	}

	now := time.Now().UTC()

	if now.Sub(d.DeliveryTime) > c.config.AckTimeout {
		c.alert(SeverityWarn, fmt.Sprintf("ack timeout exceeded [%s]", d.ID))
		return
	}

	tokens := strings.SplitN(d.ID, ".", 2)
	c.ackBufs[d.Priority].Append(tokens[1])
}

// Nack method declines the message.
func (d *Delivery) Nack() {
	c := d.consumer
	c.m.Lock()
	defer c.m.Unlock()

	if c.state == consumerStateClosing ||
		c.state == consumerStateClosed {

		panic(fmt.Sprintf("%s: can't nack on closed consumer", errPref))
	}

	now := time.Now().UTC()

	if now.Sub(d.DeliveryTime) > c.config.AckTimeout {
		c.alert(SeverityWarn, fmt.Sprintf("nack timeout exceeded [%s]", d.ID))
		return
	}

	tokens := strings.SplitN(d.ID, ".", 2)
	c.nackBufs[d.Priority].Append(
		nack{
			ID:            tokens[1],
			DeliveryCount: d.DeliveryCount,
		},
	)
}
