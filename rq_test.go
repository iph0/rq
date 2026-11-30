package rq

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-redis/redis/v8"
)

const (
	groupName = "test_group"
	queueName = "test_queue"
	appId     = "testing"
	consTag   = "testing"
)

var (
	rdb = redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:           []string{"localhost:6379"},
		MaxRetries:      3,
		MinRetryBackoff: 1000 * time.Millisecond,
		MaxRetryBackoff: 5000 * time.Millisecond,
		ReadTimeout:     5 * time.Second,
	})

	msgBody      = map[string]any{"test_key": "test_value"}
	msgBodyBytes []byte
	msgHeaders   = Headers{"test_header_key": []string{"test_header_value"}}

	idmpSeq = 0
)

func init() {
	var err error
	msgBodyBytes, err = json.Marshal(msgBody)

	if err != nil {
		panic(err)
	}
}

type alerter struct {
	t *testing.T
}

func (a *alerter) Alert(severity AlertSeverity, msg string) {
	if a.t == nil {
		return
	}

	a.t.Log(msg)
}

func TestProducer(t *testing.T) {
	ctx := context.Background()
	producer, err := NewProducer(
		ProducerConfig{
			Group:       groupName,
			Queue:       queueName,
			RedisClient: rdb,
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	t.Run("uninitialized", func(t *testing.T) {
		shouldPanic(t, func() {
			NewProducer(ProducerConfig{})
		})

		shouldPanic(t, func() {
			NewProducer(
				ProducerConfig{
					Queue: queueName,
				},
			)
		})

		shouldPanic(t, func() {
			NewProducer(
				ProducerConfig{
					Queue: queueName,
					Group: groupName,
				},
			)
		})
	})

	t.Run("errors", func(t *testing.T) {
		_, err = producer.Send(ctx, Publishing{
			Priority: PriorityHighest,
		})

		if _, ok := err.(*ValidationErrors); !ok {
			t.Fatal("error ValidationErrors was expected")
		}

		_, err = producer.Send(ctx, Publishing{
			Priority: 100,
			Body:     msgBodyBytes,
		})

		if _, ok := err.(*ValidationErrors); !ok {
			t.Fatal("error ValidationErrors was expected")
		}

		resps := producer.BulkSend(ctx, []Publishing{
			{
				Priority: 100,
				Body:     msgBodyBytes,
			},
		})

		if len(resps) != 1 {
			t.Fatal("unexpected response")
		}

		err := resps[0].Err()

		if err == nil {
			t.Fatal("expected validation errors")
		}

		if _, ok := err.(*ValidationErrors); !ok {
			t.Fatal("expected ValidationErrors type")
		}
	})

	t.Run("work", func(t *testing.T) {
		err = producer.mgr.deleteQueue(ctx, groupName, queueName, false, false)

		if err != nil {
			t.Fatal(err)
		}

		id, err := producer.Send(ctx,
			Publishing{
				Priority:      PriorityHighest,
				CorrelationID: genCorrelationID(),
				AppID:         appId,
				Headers:       msgHeaders,
				Body:          msgBodyBytes,
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		if tokens := strings.SplitN(id, ".", 2); len(tokens) < 2 ||
			tokens[0] != fmt.Sprintf("%d", PriorityHighest) {
			t.Fatalf("unexpected message ID: %s", id)
		}

		err = producer.mgr.deleteQueue(ctx, groupName, queueName, false, false)

		if err != nil {
			t.Fatal(err)
		}

		id, err = producer.Send(ctx,
			Publishing{
				Priority:      PriorityHighest,
				CorrelationID: genCorrelationID(),
				AppID:         appId,
				Headers:       msgHeaders,
				Delay:         time.Second,
				Body:          msgBodyBytes,
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		if tokens := strings.SplitN(id, ".", 2); len(tokens) < 2 ||
			tokens[0] != "d" {
			t.Fatalf("unexpected message ID: %s", id)
		}

		_, err = rdb.ScriptFlush(ctx).Result()

		if err != nil {
			t.Fatal(err)
		}

		err = producer.mgr.DeleteQueue(ctx, groupName, queueName, false, false)

		if err != nil {
			t.Fatal(err)
		}

		msgs := make([]Publishing, priorityCount+1)

		for i := 0; i < priorityCount; i++ {
			msgs[i] = Publishing{
				Priority: i,
				AppID:    appId,
				Headers:  msgHeaders,
				Body:     msgBodyBytes,
			}
		}

		msgs[priorityCount] = Publishing{
			Priority:      PriorityHighest,
			CorrelationID: genCorrelationID(),
			AppID:         appId,
			Headers:       msgHeaders,
			Delay:         time.Second,
			Body:          msgBodyBytes,
		}

		results := producer.BulkSend(ctx, msgs)

		for i, res := range results {
			if res.Err() != nil {
				t.Fatal(err)
			}

			if tokens := strings.SplitN(res.ID, ".", 2); len(tokens) < 2 ||
				(tokens[0] != fmt.Sprintf("%d", i) && tokens[0] != "d") {
				t.Fatalf("unexpected message ID: %s, %d", res.ID, i)
			}
		}
	})

	t.Run("headers", func(t *testing.T) {
		var headers Headers
		headers = headers.Clone()

		if headers != nil {
			t.Fatalf("unexpected data was returned: %+v", headers)
		}

		headers = msgHeaders.Clone()

		if !reflect.DeepEqual(headers, msgHeaders) {
			t.Fatalf("unexpected data was returned: %+v", headers)
		}

		newTestKey := "new_test_key"
		newTestValue := "new_test_value"

		headers.Set(newTestKey, newTestValue)
		headers.Add(newTestKey, newTestValue+"2")
		firstVal := headers.Get(newTestKey)

		if firstVal != newTestValue {
			t.Fatalf("unexpected data was returned: %+v", firstVal)
		}

		emptyStr := headers.Get("not_existing_key")

		if emptyStr != "" {
			t.Fatalf("unexpected data was returned: %+v", emptyStr)
		}

		values := headers.Values(newTestKey)
		expValues := []string{newTestValue, newTestValue + "2"}

		if !reflect.DeepEqual(values, expValues) {
			t.Fatalf("unexpected data was returned: %+v", values)
		}

		headers.Del(newTestKey)

		if !reflect.DeepEqual(headers, msgHeaders) {
			t.Fatalf("unexpected data was returned: %+v", headers)
		}
	})

	t.Run("work_idempotency_enabled", func(t *testing.T) {
		manager, err := NewManager(ManagerConfig{
			RedisClient: rdb,
		})

		if err != nil {
			t.Fatal(err)
		}

		producer, err := NewProducer(
			ProducerConfig{
				Group:             groupName,
				Queue:             queueName,
				RedisClient:       rdb,
				EnableIdempotency: true,
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		err = manager.deleteQueue(ctx, groupName, queueName, false, false)

		if err != nil {
			t.Fatal(err)
		}

		corrID := genCorrelationID()

		for i := 0; i < 2; i++ {
			_, err := producer.Send(ctx,
				Publishing{
					Priority:      PriorityHighest,
					CorrelationID: corrID,
					AppID:         appId,
					Headers:       msgHeaders,
					Body:          msgBodyBytes,
				},
			)

			if i > 0 {
				if err != nil {
					if !strings.HasPrefix(err.Error(), "DUPFOUND") {
						t.Fatalf("Unexpected error returned: %s", err)
					}
				} else {
					t.Fatal("error DUPFOUND was expected")
				}

				continue
			}

			if err != nil {
				t.Fatal(err)
			}
		}
	})

	t.Run("work_idempotency_disabled", func(t *testing.T) {
		manager, err := NewManager(ManagerConfig{
			RedisClient: rdb,
		})

		if err != nil {
			t.Fatal(err)
		}

		producer, err := NewProducer(
			ProducerConfig{
				Group:             groupName,
				Queue:             queueName,
				RedisClient:       rdb,
				EnableIdempotency: false,
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		err = manager.deleteQueue(ctx, groupName, queueName, false, false)

		if err != nil {
			t.Fatal(err)
		}

		corrID := genCorrelationID()

		for i := 0; i < 2; i++ {
			_, err := producer.Send(ctx,
				Publishing{
					Priority:      PriorityHighest,
					CorrelationID: corrID,
					AppID:         appId,
					Headers:       msgHeaders,
					Body:          msgBodyBytes,
				},
			)

			if err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestConsumer(t *testing.T) {
	ctx := context.Background()
	producer, err := NewProducer(
		ProducerConfig{
			Group:       groupName,
			Queue:       queueName,
			RedisClient: rdb,
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	t.Run("uninitialized", func(t *testing.T) {
		shouldPanic(t, func() {
			NewConsumer(ConsumerConfig{})
		})

		shouldPanic(t, func() {
			NewConsumer(
				ConsumerConfig{
					Queue: queueName,
				},
			)
		})

		shouldPanic(t, func() {
			NewConsumer(
				ConsumerConfig{
					Queue: queueName,
					Group: groupName,
				},
			)
		})

		shouldPanic(t, func() {
			NewConsumer(
				ConsumerConfig{
					Queue: queueName,
					Group: groupName,
					Tag:   consTag,
				},
			)
		})
	})

	t.Run("work", func(t *testing.T) {
		t.Run("reading", func(t *testing.T) {
			msgsToSend := make([]Publishing, priorityCount)

			for i := 0; i < priorityCount; i++ {
				msgsToSend[i] = Publishing{
					Priority:      i,
					CorrelationID: genCorrelationID(),
					AppID:         appId,
					Headers:       msgHeaders,
					Body:          msgBodyBytes,
				}
			}

			resps := producer.BulkSend(ctx, msgsToSend)

			for _, resp := range resps {
				if resp.Err() != nil {
					t.Fatal(resp.Err())
				}
			}

			consumer, err := NewConsumer(
				ConsumerConfig{
					Group:                    groupName,
					Queue:                    queueName,
					Tag:                      consTag,
					RedisClient:              rdb,
					AckBufferFlushInterval:   time.Millisecond,
					AckBufferFlushThreshold:  1,
					NackBufferFlushInterval:  time.Millisecond,
					NackBufferFlushThreshold: 1,
					ReadBlock:                10 * time.Millisecond,
					MaxDeliveryCount:         1,
					DeferredCheckInterval:    time.Millisecond,
					Alerter:                  &alerter{t},
				},
			)

			if err != nil {
				t.Fatal(err)
			}

			if tokens := strings.SplitN(consumer.Name(), ".", 2); len(tokens) < 2 ||
				tokens[0] != consTag {
				t.Fatalf("unexpected consumer name: %s", consumer.Name())
			}

			// Checking that consumer recovers consumer group
			_, err = rdb.XGroupDestroy(ctx, fmt.Sprintf("%s.{%s.%s}.%d", RedisNS,
				groupName, queueName, PriorityHighest), consumerGroup).Result()

			if err != nil {
				t.Fatal(err)
			}

			_ = consumer.Consume(ctx)
			time.AfterFunc(100*time.Millisecond, func() {
				consumer.Cancel()
			})

			// Checking that state is correct
			msgs := consumer.Consume(ctx)
			var msg Delivery
			var i = 0

			for msg = range msgs {
				expMsg := baseMessage{
					ID:            msg.ID,
					Priority:      msg.Priority,
					CorrelationID: msg.CorrelationID,
					AppID:         appId,
					Headers:       msgHeaders,
					Body:          msgBodyBytes,
					SendTime:      msg.SendTime,
				}

				if !reflect.DeepEqual(msg.baseMessage, expMsg) {
					t.Fatalf("unexpected data was returned: %+v not equal to %+v",
						msg.baseMessage, expMsg)
				}

				if msg.DeliveryCount != 1 {
					t.Fatalf("unexpected delivery count: %d", msg.DeliveryCount)
				}

				if msg.Priority == PriorityHighest {
					msg.Nack()
				} else {
					msg.Ack()
				}

				i++
			}

			// Checking that state is correct
			consumer.Cancel()

			consumer.Close()

			// Checking that state is correct
			consumer.Close()

			shouldPanic(t, func() {
				consumer.Consume(ctx)
			})

			shouldPanic(t, func() {
				msg.Ack()
			})

			shouldPanic(t, func() {
				msg.Nack()
			})
		})

		t.Run("claiming", func(t *testing.T) {
			_, err = producer.Send(ctx,
				Publishing{
					Priority:      PriorityHighest,
					CorrelationID: genCorrelationID(),
					AppID:         appId,
					Headers:       msgHeaders,
					Body:          msgBodyBytes,
				},
			)

			if err != nil {
				t.Fatal(err)
			}

			consumer, err := NewConsumer(
				ConsumerConfig{
					Group:                  groupName,
					Queue:                  queueName,
					Tag:                    consTag,
					RedisClient:            rdb,
					AckBufferFlushInterval: 5 * time.Millisecond,
					ClaimInterval:          10 * time.Millisecond,
					AckTimeout:             5 * time.Millisecond,
					MaxDeliveryCount:       2,
					ReadBlock:              10 * time.Millisecond,
					Alerter:                &alerter{t},
				},
			)

			if err != nil {
				t.Fatal(err)
			}

			msgs := consumer.Consume(ctx)
			msg := <-msgs

			// Waiting for claiming and exceeding of delivery count
			time.Sleep(100 * time.Millisecond)
			msg.Ack()

			consumer.Cancel()
			consumer.Close()
		})
	})

	t.Run("context cancelling", func(t *testing.T) {
		ctx, cancel := context.WithCancel(ctx)
		id, err := producer.Send(ctx,
			Publishing{
				Priority:      PriorityHighest,
				CorrelationID: genCorrelationID(),
				AppID:         appId,
				Headers:       msgHeaders,
				Body:          msgBodyBytes,
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		consumer, err := NewConsumer(
			ConsumerConfig{
				Group:                   groupName,
				Queue:                   queueName,
				Tag:                     consTag,
				RedisClient:             rdb,
				AckBufferFlushThreshold: 1000,
				Alerter:                 &alerter{},
				AckBufferFlushInterval:  5 * time.Millisecond,
				ClaimInterval:           5 * time.Millisecond,
				AckTimeout:              5 * time.Millisecond,
				MaxDeliveryCount:        2,
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		msgs := consumer.Consume(ctx)
		msg := <-msgs

		// Waiting for claiming
		time.Sleep(50 * time.Millisecond)

		// Block client's requests
		_, err = rdb.ClientPause(ctx, 100*time.Millisecond).Result()

		if err != nil {
			t.Fatal(err)
		}

		msg.Ack()

		// Waiting for blocking of ack request
		time.Sleep(20 * time.Millisecond)

		cancel()
		consumer.rwg.Wait()
		consumer.cwg.Wait()

		// Cleaning
		_, err = consumer.mgr.DeleteMessages(context.Background(),
			groupName, queueName, id)

		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestManager(t *testing.T) {
	ctx := context.Background()
	group := "test_manager_group"
	manager, err := NewManager(ManagerConfig{
		RedisClient: rdb,
	})

	if err != nil {
		t.Fatal(err)
	}

	t.Run("uninitialized", func(t *testing.T) {
		shouldPanic(t, func() {
			NewManager(ManagerConfig{})
		})

		shouldPanic(t, func() {
			manager.ListQueues(ctx, "", nil, 0, 0)
		})

		shouldPanic(t, func() {
			manager.GetQueueInfo(ctx, "", "")
		})

		shouldPanic(t, func() {
			manager.GetQueueInfo(ctx, group, "")
		})

		shouldPanic(t, func() {
			manager.ListMessages(ctx, "", "", "", "", 0)
		})

		shouldPanic(t, func() {
			manager.ListMessages(ctx, group, "", "", "", 0)
		})

		shouldPanic(t, func() {
			manager.ListDeferredMessages(ctx, "", "", 0, -1)
		})

		shouldPanic(t, func() {
			manager.ListDeferredMessages(ctx, group, "", 0, -1)
		})

		shouldPanic(t, func() {
			manager.EnsureQueue(ctx, "", "")
		})

		shouldPanic(t, func() {
			manager.EnsureQueue(ctx, group, "")
		})

		shouldPanic(t, func() {
			manager.DeleteGroup(ctx, "")
		})

		shouldPanic(t, func() {
			manager.DeleteQueue(ctx, "", "", false, false)
		})

		shouldPanic(t, func() {
			manager.DeleteQueue(ctx, group, "", false, false)
		})

		shouldPanic(t, func() {
			manager.DeleteConsumers(ctx, "", "", 0)
		})

		shouldPanic(t, func() {
			manager.DeleteConsumers(ctx, group, "", 0)
		})

		shouldPanic(t, func() {
			manager.DeleteMessages(ctx, "", "")
		})

		shouldPanic(t, func() {
			manager.DeleteMessages(ctx, group, "")
		})

		shouldPanic(t, func() {
			manager.DeleteDeferredMessages(ctx, "", "")
		})

		shouldPanic(t, func() {
			manager.DeleteDeferredMessages(ctx, group, "")
		})
	})

	t.Run("errors", func(t *testing.T) {
		queue := "test_manager_errors_queue"

		_, _, err = manager.ListQueues(ctx, group, nil, 0, 0)

		if err != ErrGroupNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.GetQueueInfo(ctx, group, queue)

		if err != ErrGroupNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.ListMessages(ctx, group, queue, "", "", 0)

		if err != ErrGroupNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.ListDeferredMessages(ctx, group, queue, 0, -1)

		if err != ErrGroupNotFound {
			t.Fatal("error was expected")
		}

		err = manager.DeleteGroup(ctx, group)

		if err != ErrGroupNotFound {
			t.Fatal("error was expected")
		}

		err = manager.DeleteQueue(ctx, group, queue, false, false)

		if err != ErrGroupNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.DeleteConsumers(ctx, group, queue, 0)

		if err != ErrGroupNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.DeleteMessages(ctx, group, queue, "foo")

		if err != ErrGroupNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.DeleteDeferredMessages(ctx, group, queue, "foo")

		if err != ErrGroupNotFound {
			t.Fatal("error was expected")
		}

		err = manager.EnsureQueue(ctx, group, queue)

		if err != nil {
			t.Fatal(err)
		}

		_, _, err = manager.HealQueues(ctx)

		if err != nil {
			t.Fatal(err)
		}

		notExistingQueue := queue + "2"

		_, err = manager.GetQueueInfo(ctx, group, notExistingQueue)

		if err != ErrQueueNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.ListMessages(ctx, group, notExistingQueue, "", "", 0)

		if err != ErrQueueNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.ListDeferredMessages(ctx, group, notExistingQueue, 0, -1)

		if err != ErrQueueNotFound {
			t.Fatal("error was expected")
		}

		err = manager.DeleteQueue(ctx, group, notExistingQueue, false, false)

		if err != ErrQueueNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.DeleteConsumers(ctx, group, notExistingQueue, 0)

		if err != ErrQueueNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.DeleteMessages(ctx, group, notExistingQueue, "0.123")

		if err != ErrQueueNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.DeleteDeferredMessages(ctx, group, notExistingQueue, "d.123")

		if err != ErrQueueNotFound {
			t.Fatal("error was expected")
		}

		_, err = manager.ListMessages(ctx, group, queue, "-", "foo.0", 10)

		if _, ok := err.(*ArgumentError); !ok {
			t.Fatal("error ArgumentError was expected")
		}

		_, err = manager.ListMessages(ctx, group, queue, "bar", "+", 10)

		if _, ok := err.(*ArgumentError); !ok {
			t.Fatal("error ArgumentError was expected")
		}

		_, err = manager.ListMessages(ctx, group, queue, "10.123", "+", 10)

		if _, ok := err.(*ArgumentError); !ok {
			t.Fatal("error ArgumentError was expected")
		}

		_, err = manager.ListMessages(ctx, group, queue, "1.foo", "+", 10)

		if _, ok := err.(*ArgumentError); !ok {
			t.Fatal("error ArgumentError was expected")
		}

		// Add bad messages
		stream := fmt.Sprintf("%s.{%s.%s}.%d", RedisNS, group, queue,
			PriorityHighest)
		badMsgs := map[string]any{
			"priority": "foo",
			"headers":  "bar",
		}

		for key, val := range badMsgs {
			id, err := rdb.XAdd(ctx, &redis.XAddArgs{
				Stream: stream,
				ID:     "*",
				Values: map[string]any{
					key: val,
				},
			}).Result()

			if err != nil {
				t.Fatal(err)
			}

			_, err = manager.ListMessages(ctx, group, queue, "-", "+", 10)

			if err == nil {
				t.Fatal("error was expected")
			}

			_, err = rdb.XDel(ctx, stream, id).Result()

			if err != nil {
				t.Fatal(err)
			}
		}

		_, err = manager.DeleteMessages(ctx, group, queue, "foo")

		if _, ok := err.(*ArgumentError); !ok {
			t.Fatal("error ArgumentError was expected")
		}

		_, err = manager.DeleteMessages(ctx, group, queue, "foo.123")

		if _, ok := err.(*ArgumentError); !ok {
			t.Fatal("error ArgumentError was expected")
		}

		_, err = manager.DeleteMessages(ctx, group, queue, "9.123")

		if _, ok := err.(*ArgumentError); !ok {
			t.Fatal("error ArgumentError was expected")
		}

		_, err = manager.DeleteDeferredMessages(ctx, group, queue, "foo")

		if _, ok := err.(*ArgumentError); !ok {
			t.Fatal("error ArgumentError was expected")
		}

		_, err = manager.DeleteDeferredMessages(ctx, group, queue, "foo.123")

		if _, ok := err.(*ArgumentError); !ok {
			t.Fatal("error ArgumentError was expected")
		}

		// Cleaning
		err = manager.DeleteQueue(ctx, group, queue, false, false)

		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("work", func(t *testing.T) {
		queue := "test_manager_queue"
		err = manager.EnsureQueue(ctx, group, queue)

		if err != nil {
			t.Fatal(err)
		}

		producer, err := NewProducer(
			ProducerConfig{
				Group:       group,
				Queue:       queue,
				RedisClient: rdb,
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		id, err := producer.Send(ctx,
			Publishing{
				Priority:      PriorityHighest,
				CorrelationID: genCorrelationID(),
				AppID:         appId,
				Headers:       msgHeaders,
				Body:          msgBodyBytes,
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		grpExists, err := manager.GroupExists(ctx, group)

		if err != nil {
			t.Fatal(err)
		} else if !grpExists {
			t.Fatalf("group should exists: %s", group)
		}

		quExists, err := manager.QueueExists(ctx, group, queue)

		if err != nil {
			t.Fatal(err)
		} else if !quExists {
			t.Fatalf("queue should exists: %s", queue)
		}

		groupInfoList, _, err := manager.ListGroups(ctx,
			func(arr []*GroupInfo) func(int, int) bool {
				return func(i, j int) bool { return arr[i].Name < arr[j].Name }
			}, 0, 0)

		if err != nil {
			t.Fatal(err)
		}

		var groupInfo *GroupInfo

		for _, gi := range groupInfoList {
			if gi.Name == group {
				groupInfo = gi
			}
		}

		if groupInfo == nil {
			t.Fatalf("group was not found: %s", group)
		}

		if len(groupInfo.Queues) != 1 {
			t.Fatalf("unexpected queues count: %d", len(groupInfo.Queues))
		}

		shortQueueInfo := groupInfo.Queues[0]
		expShortQueueInfo := &QueueInfoShort{
			Name:           queue,
			Group:          group,
			TotalCount:     1,
			ReadyCount:     1,
			UnackedCount:   0,
			DeferredCount:  0,
			ConsumersCount: 0,
		}

		if !reflect.DeepEqual(shortQueueInfo, expShortQueueInfo) {
			t.Fatalf("unexpected data was returned: %+v", shortQueueInfo)
		}

		shortGroupInfoList, _, err := manager.ListGroupsShort(ctx,
			func(arr []*GroupInfoShort) func(int, int) bool {
				return func(i, j int) bool { return arr[i].Name > arr[j].Name }
			}, -1, 10)

		if err != nil {
			t.Fatal(err)
		}

		var shortGroupInfo *GroupInfoShort

		for _, sgi := range shortGroupInfoList {
			if sgi.Name == group {
				shortGroupInfo = sgi
			}
		}

		if shortGroupInfo == nil {
			t.Fatalf("group was not found: %s", group)
		}

		if shortGroupInfo.QueuesCount != 1 {
			t.Fatalf("unexpected queues count: %d", shortGroupInfo.QueuesCount)
		}

		shortQueueInfoList, total, err := manager.ListQueues(ctx, group,
			func(arr []*QueueInfoShort) func(int, int) bool {
				return func(i, j int) bool { return arr[i].Name < arr[j].Name }
			}, 0, 10)

		if err != nil {
			t.Fatal(err)
		}

		if total != 1 {
			t.Fatalf("unexpected queues total count: %d", total)
		}

		if !reflect.DeepEqual(shortQueueInfoList[0], expShortQueueInfo) {
			t.Fatalf("unexpected data was returned: %+v", shortQueueInfoList[0])
		}

		shortQueueInfoList, _, err = manager.ListQueuesAll(ctx,
			func(arr []*QueueInfoShort) func(int, int) bool {
				return func(i, j int) bool { return arr[i].Group < arr[j].Group }
			}, 0, 10)

		if err != nil {
			t.Fatal(err)
		}

		shortQueueInfo = nil

		for _, sqi := range shortQueueInfoList {
			if sqi.Name == queue {
				shortQueueInfo = sqi
			}
		}

		if shortQueueInfo == nil {
			t.Fatalf("queue was not found: %s", queue)
		}

		if !reflect.DeepEqual(shortQueueInfo, expShortQueueInfo) {
			t.Fatalf("unexpected data was returned: %+v", shortQueueInfo)
		}

		shortQueueInfoMinList, total, err := manager.ListQueuesMinimal(ctx, group,
			func(arr []*QueueInfoMinimal) func(int, int) bool {
				return func(i, j int) bool { return arr[i].Name < arr[j].Name }
			}, 0, 10)

		if err != nil {
			t.Fatal(err)
		}

		if total != 1 {
			t.Fatalf("unexpected queues total count: %d", total)
		}

		expShortQueueInfoMin := &QueueInfoMinimal{
			Name:       queue,
			Group:      group,
			TotalCount: 1,
		}

		if !reflect.DeepEqual(shortQueueInfoMinList[0], expShortQueueInfoMin) {
			t.Fatalf("unexpected data was returned: %+v", shortQueueInfoMinList[0])
		}

		// startPr < stopPr
		msgs, err := manager.ListMessages(ctx, group, queue, "(0.0-0", "+", 10)

		if err != nil {
			t.Fatal(err)
		}

		if len(msgs) != 1 {
			t.Fatalf("unexpected messages count: %d", len(msgs))
		}

		expMsg := Message{
			baseMessage: baseMessage{
				ID:            id,
				Priority:      PriorityHighest,
				CorrelationID: msgs[0].CorrelationID,
				AppID:         appId,
				Headers:       msgHeaders,
				Body:          msgBodyBytes,
				SendTime:      msgs[0].SendTime,
			},
		}

		if !reflect.DeepEqual(msgs[0], expMsg) {
			t.Fatalf("unexpected data was returned: %+v", msgs[0])
		}

		// startPr == stopPr
		msgList, err := manager.ListMessages(ctx, group, queue, "-", id, 10)

		if err != nil {
			t.Fatal(err)
		}

		if len(msgList) != 1 {
			t.Fatalf("unexpected messages count: %d", len(msgList))
		}

		// startPr > stopPr
		msgList, err = manager.ListMessages(ctx, group, queue, "+", "-", 10)

		if err != nil {
			t.Fatal(err)
		}

		if len(msgList) > 0 {
			t.Fatalf("unexpected messages count: %d", len(msgList))
		}

		msgsToDelete := make([]string, len(msgs))

		for i, msg := range msgs {
			msgsToDelete[i] = msg.ID
		}

		deletedCount, err := manager.DeleteMessages(ctx, group, queue)

		if err != nil {
			t.Fatal(err)
		}

		if deletedCount != 0 {
			t.Fatalf("unexpected deleted count: %d", deletedCount)
		}

		deletedCount, err = manager.DeleteMessages(ctx, group, queue,
			msgsToDelete...)

		if err != nil {
			t.Fatal(err)
		}

		if int(deletedCount) != len(msgsToDelete) {
			t.Fatalf("unexpected deleted count: %d", deletedCount)
		}

		id, err = producer.Send(ctx,
			Publishing{
				Priority:      PriorityHighest,
				CorrelationID: genCorrelationID(),
				AppID:         appId,
				Headers:       msgHeaders,
				Delay:         time.Second,
				Body:          msgBodyBytes,
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		rawId := strings.TrimPrefix(id, "d.")
		nowSecsStr := strings.SplitN(rawId, "-", 2)[0]
		nowSecs, err := strconv.ParseInt(nowSecsStr, 10, 64)

		if err != nil {
			t.Fatal(err)
		}

		defUntil := time.Unix(nowSecs+1, 0)

		msgs, err = manager.ListDeferredMessages(ctx, group, queue, 0, -1)

		if err != nil {
			t.Fatal(err)
		}

		if len(msgs) != 1 {
			t.Fatalf("unexpected messages count: %d", len(msgs))
		}

		expMsg = Message{
			baseMessage: baseMessage{
				ID:            id,
				Priority:      PriorityHighest,
				CorrelationID: msgs[0].CorrelationID,
				AppID:         appId,
				Headers:       msgHeaders,
				Body:          msgBodyBytes,
				SendTime:      msgs[0].SendTime,
			},
			DeferredUntil: &defUntil,
		}

		if !reflect.DeepEqual(msgs[0], expMsg) {
			t.Fatalf("unexpected data was returned: %+v", msgs[0])
		}

		msgsToDelete = make([]string, len(msgs))

		for i, msg := range msgs {
			msgsToDelete[i] = msg.ID
		}

		deletedCount, err = manager.DeleteDeferredMessages(ctx, group, queue)

		if err != nil {
			t.Fatal(err)
		}

		if deletedCount != 0 {
			t.Fatalf("unexpected deleted count: %d", deletedCount)
		}

		deletedCount, err = manager.DeleteDeferredMessages(ctx, group, queue,
			msgsToDelete...)

		if err != nil {
			t.Fatal(err)
		}

		if int(deletedCount) != len(msgsToDelete) {
			t.Fatalf("unexpected deleted count: %d", deletedCount)
		}

		_, err = rdb.XGroupCreateConsumer(ctx,
			fmt.Sprintf("%s.{%s.%s}.%d", RedisNS, group, queue, PriorityHighest),
			consumerGroup, "test_consumer").Result()

		if err != nil {
			t.Fatal(err)
		}

		queueInfo, err := manager.GetQueueInfo(ctx, group, queue)

		if err != nil {
			t.Fatal(err)
		}

		if len(queueInfo.Streams) != priorityCount {
			t.Fatalf("unexpected streams count: %d", len(queueInfo.Streams))
		}

		expQueueInfo := &QueueInfo{
			Name:          queue,
			Group:         group,
			TotalCount:    0,
			ReadyCount:    0,
			UnackedCount:  0,
			DeferredCount: 0,
			Streams:       queueInfo.Streams,
		}

		if !reflect.DeepEqual(queueInfo, expQueueInfo) {
			t.Fatalf("unexpected data was returned: %+v", queueInfo)
		}

		// Waiting for idle > millisecond
		time.Sleep(5 * time.Millisecond)

		consCount, err := manager.DeleteConsumers(ctx, group, queue,
			time.Millisecond)

		if err != nil {
			t.Fatal(err)
		}

		if consCount != 1 {
			t.Fatalf("unexpected consumers count: %d", consCount)
		}

		err = manager.DeleteGroup(ctx, group)

		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestQueueOverseer(t *testing.T) {
	t.Run("uninitialized", func(t *testing.T) {
		shouldPanic(t, func() {
			NewQueueOverseer(QueueOverseerConfig{})
		})

		shouldPanic(t, func() {
			NewQueueOverseer(
				QueueOverseerConfig{
					Queue: queueName,
				},
			)
		})

		shouldPanic(t, func() {
			NewQueueOverseer(
				QueueOverseerConfig{
					Queue: queueName,
					Group: groupName,
				},
			)
		})
	})

	t.Run("work", func(t *testing.T) {
		queueOvr, err := NewQueueOverseer(
			QueueOverseerConfig{
				Group:                   groupName,
				Queue:                   queueName,
				IdleConsumerTimeout:     1 * time.Millisecond,
				DeleteConsumersInterval: 100 * time.Millisecond,
				RedisClient:             rdb,
				Alerter:                 &alerter{t},
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		queueOvr.Run()

		// Checking that state is correct
		queueOvr.Run()

		// Waiting while overseer works
		time.Sleep(1000 * time.Millisecond)

		queueOvr.Stop()

		// Checking that state is correct
		queueOvr.Stop()
	})
}

func TestGlobalOverseer(t *testing.T) {
	t.Run("work", func(t *testing.T) {
		globOvr, err := NewGlobalOverseer(
			GlobalOverseerConfig{
				HealQueuesInterval: 100 * time.Millisecond,
				RedisClient:        rdb,
				Alerter:            &alerter{t},
			},
		)

		if err != nil {
			t.Fatal(err)
		}

		globOvr.Run()

		// Checking that state is correct
		globOvr.Run()

		// Waiting while overseer works
		time.Sleep(1000 * time.Millisecond)

		globOvr.Stop()

		// Checking that state is correct
		globOvr.Stop()
	})
}

func shouldPanic(t *testing.T, f func()) {
	t.Helper()

	defer func() { recover() }()
	f()

	t.Fatalf("there should be panic")
}

func genCorrelationID() string {
	id := fmt.Sprintf("%d-%d-%d", os.Getppid(), time.Now().Unix(), idmpSeq)
	idmpSeq++

	return id
}
