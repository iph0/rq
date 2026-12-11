package rq_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/iph0/rq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHeaders(t *testing.T) {
	headers := make(rq.Headers)
	headers.Add("key", "first")
	headers.Add("key", "second")

	assert.Equal(t, "first", headers.Get("key"))
	assert.Equal(t, []string{"first", "second"}, headers.Values("key"))

	headers.Set("key", "replacement")
	assert.Equal(t, []string{"replacement"}, headers.Values("key"))

	headers.Del("key")
	headers.Del("missing")
	assert.Empty(t, headers.Get("key"))
	assert.Nil(t, headers.Values("key"))

	headers["empty"] = []string{}
	headers["nil"] = nil
	for _, key := range []string{"missing", "empty", "nil"} {
		assert.Empty(t, headers.Get(key), "header %q", key)
	}

	var nilHeaders rq.Headers
	assert.Empty(t, nilHeaders.Get("missing"))
	assert.Nil(t, nilHeaders.Values("missing"))
	assert.Nil(t, nilHeaders.Clone())
	assert.NotPanics(t, func() { nilHeaders.Del("missing") })
}

func TestHeadersCloneIsIndependent(t *testing.T) {
	original := rq.Headers{"a": {"one", "two"}, "b": {"three"}}
	clone := original.Clone()
	require.Equal(t, original, clone)

	clone["a"][0] = "changed"
	clone.Add("a", "four")
	clone.Del("b")
	clone.Set("c", "new")
	assert.Equal(t, rq.Headers{"a": {"one", "two"}, "b": {"three"}}, original)

	original["a"][1] = "original only"
	assert.Equal(t, []string{"changed", "two", "four"}, clone.Values("a"))

	emptyClone := (rq.Headers{}).Clone()
	assert.NotNil(t, emptyClone)
	assert.Empty(t, emptyClone)
}

func TestPublishingValidate(t *testing.T) {
	tests := []struct {
		name  string
		body  []byte
		valid bool
	}{
		{name: "nil", body: nil},
		{name: "empty", body: []byte{}},
		{name: "text", body: []byte("hello"), valid: true},
		{name: "binary", body: []byte{0, 255}, valid: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			message := rq.Publishing{Body: test.body}
			err := message.Validate()
			if test.valid {
				assert.NoError(t, err)
				return
			}

			var validation *rq.ValidationErrors
			require.ErrorAs(t, err, &validation)
			require.Len(t, validation.FieldErrs, 1)
			assert.Equal(t, "Body", validation.FieldErrs[0].FieldName)
		})
	}
}

func TestPublishingSlice(t *testing.T) {
	tests := []struct {
		name    string
		message rq.Publishing
	}{
		{
			name:    "body only",
			message: rq.Publishing{Body: []byte{0, 255}},
		},
		{
			name: "metadata",
			message: rq.Publishing{
				Body:          []byte("hello"),
				CorrelationID: "request",
				AppID:         "app",
				Headers:       rq.Headers{"key": {"a", "b"}},
				Delay:         time.Hour,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			values, err := test.message.Slice()
			require.NoError(t, err)
			require.Zero(t, len(values)%2, "fields must be key-value pairs")

			fields := make(map[string]any)
			for i := 0; i < len(values); i += 2 {
				key, ok := values[i].(string)
				require.True(t, ok, "field name must be a string")
				require.NotContains(t, fields, key, "field names must be unique")
				fields[key] = values[i+1]
			}

			expected := map[string]any{"body": test.message.Body}
			if test.message.CorrelationID != "" {
				expected["correlation_id"] = test.message.CorrelationID
			}
			if test.message.AppID != "" {
				expected["app_id"] = test.message.AppID
			}
			if len(test.message.Headers) > 0 {
				headers, err := json.Marshal(test.message.Headers)
				require.NoError(t, err)
				expected["headers"] = string(headers)
			}

			assert.Equal(t, expected, fields)
		})
	}
}

func TestPublicErrorsAndSendResponse(t *testing.T) {
	validation := &rq.ValidationErrors{
		FieldErrs: []rq.FieldError{
			{FieldName: "a", Message: "first"},
			{FieldName: "b", Message: "second"},
		},
	}
	assert.EqualError(t, validation, "first; second")
	assert.Empty(t, (&rq.ValidationErrors{}).Error())

	argument := &rq.ArgumentError{ArgName: "ids", Message: "invalid ID"}
	assert.EqualError(t, argument, "invalid ID")

	for _, err := range []error{nil, argument} {
		response := rq.NewSendResponse(3, "message-id", err)
		assert.Equal(t, 3, response.Index)
		assert.Equal(t, "message-id", response.ID)
		assert.ErrorIs(t, response.Err(), err)
	}
}

func TestConstructorsRejectMissingConfiguration(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "localhost:0"})
	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	tests := []struct {
		name      string
		construct func()
	}{
		{"manager/client", func() {
			rq.NewManager(rq.ManagerConfig{})
		}},
		{"producer/queue", func() {
			rq.NewProducer(rq.ProducerConfig{Group: "g", RedisClient: client})
		}},
		{"producer/group", func() {
			rq.NewProducer(rq.ProducerConfig{Queue: "q", RedisClient: client})
		}},
		{"producer/client", func() {
			rq.NewProducer(rq.ProducerConfig{Group: "g", Queue: "q"})
		}},
		{"producer/deferred TTL", func() {
			rq.NewProducer(rq.ProducerConfig{
				Group: "g", Queue: "q", RedisClient: client, DeferredMaxTTL: time.Millisecond,
			})
		}},
		{"consumer/queue", func() {
			rq.NewConsumer(rq.ConsumerConfig{Group: "g", Tag: "t", RedisClient: client})
		}},
		{"consumer/group", func() {
			rq.NewConsumer(rq.ConsumerConfig{Queue: "q", Tag: "t", RedisClient: client})
		}},
		{"consumer/tag", func() {
			rq.NewConsumer(rq.ConsumerConfig{Group: "g", Queue: "q", RedisClient: client})
		}},
		{"consumer/client", func() {
			rq.NewConsumer(rq.ConsumerConfig{Group: "g", Queue: "q", Tag: "t"})
		}},
		{"queue overseer/queue", func() {
			rq.NewQueueOverseer(rq.QueueOverseerConfig{Group: "g", RedisClient: client})
		}},
		{"queue overseer/group", func() {
			rq.NewQueueOverseer(rq.QueueOverseerConfig{Queue: "q", RedisClient: client})
		}},
		{"queue overseer/client", func() {
			rq.NewQueueOverseer(rq.QueueOverseerConfig{Group: "g", Queue: "q"})
		}},
		{"global overseer/client", func() {
			rq.NewGlobalOverseer(rq.GlobalOverseerConfig{})
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Panics(t, test.construct)
		})
	}
}

func TestSendConsumeAck(t *testing.T) {
	for _, name := range []string{"messages", "jobs.{shared}.priority"} {
		t.Run(name, func(t *testing.T) {
			queue := newTestQueue(t)
			queue.name = name
			producer := queue.newProducer()
			consumer := queue.newConsumer()
			assert.True(t, strings.HasPrefix(consumer.Name(), "blackbox."))

			message := rq.Publishing{
				Body:          []byte{0, 255, 128, '\n'},
				AppID:         "app",
				CorrelationID: "request",
				Headers:       rq.Headers{"unicode": {"привет", "世界"}},
			}
			beforeSend := time.Now().UTC()
			id := queue.send(producer, message)
			queue.assertCounts(queueCounts{ready: 1})

			deliveries := consumer.Consume()
			assert.Equal(t, deliveries, consumer.Consume())

			delivery := receive(t, deliveries)
			assert.Equal(t, id, delivery.ID)
			assertDelivery(t, message, delivery)
			assert.EqualValues(t, 1, delivery.DeliveryCount)
			assert.False(t, delivery.SendTime.Before(beforeSend))
			assert.False(t, delivery.DeliveryTime.Before(delivery.SendTime))
			assert.False(t, delivery.DeliveryTime.After(time.Now()))
			queue.assertCounts(queueCounts{unacked: 1})

			require.NoError(t, delivery.Ack())
			queue.waitEmpty()
		})
	}
}

func TestBulkSendReportsEachResult(t *testing.T) {
	queue := newTestQueue(t)
	producer := queue.newProducer()
	messages := []rq.Publishing{
		{Body: []byte("first")},
		{},
		{Body: []byte("second")},
		{Body: []byte{}},
	}
	responses := producer.BulkSend(queue.ctx, messages)
	require.Len(t, responses, len(messages))

	expectedBodies := make(map[string]string)
	for i, response := range responses {
		require.NotNil(t, response)
		assert.Equal(t, i, response.Index)

		if len(messages[i].Body) == 0 {
			var validation *rq.ValidationErrors
			assert.ErrorAs(t, response.Err(), &validation)
			assert.Empty(t, response.ID)
			continue
		}

		require.NoError(t, response.Err())
		require.NotEmpty(t, response.ID)
		expectedBodies[response.ID] = string(messages[i].Body)
	}
	require.Len(t, expectedBodies, 2)

	stored, err := queue.manager.ListMessages(queue.ctx, queue.group, queue.name, "", "", 0)
	require.NoError(t, err)
	require.Len(t, stored, 2)
	for _, message := range stored {
		require.Contains(t, expectedBodies, message.ID)
		assert.Equal(t, expectedBodies[message.ID], string(message.Body))
	}
	queue.assertCounts(queueCounts{ready: 2})
	assert.Empty(t, producer.BulkSend(queue.ctx, nil))

	id, err := producer.Send(queue.ctx, rq.Publishing{})
	var validation *rq.ValidationErrors
	assert.ErrorAs(t, err, &validation)
	assert.Empty(t, id)
	queue.assertCounts(queueCounts{ready: 2})
}

func TestPublishingIdempotency(t *testing.T) {
	tests := []struct {
		name    string
		enabled bool
	}{
		{name: "disabled"},
		{name: "enabled", enabled: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			queue := newTestQueue(t)
			producer := queue.newProducer(func(config *rq.ProducerConfig) {
				config.EnableIdempotency = test.enabled
			})
			message := rq.Publishing{Body: []byte("same request"), CorrelationID: "request"}
			firstID := queue.send(producer, message)
			secondID, err := producer.Send(queue.ctx, message)

			if test.enabled {
				assert.Error(t, err)
				assert.Empty(t, secondID)
				queue.assertCounts(queueCounts{ready: 1})
			} else {
				require.NoError(t, err)
				assert.NotEmpty(t, secondID)
				assert.NotEqual(t, firstID, secondID)
				queue.assertCounts(queueCounts{ready: 2})
			}

			message.CorrelationID = ""
			responses := producer.BulkSend(queue.ctx, []rq.Publishing{message, message})
			require.Len(t, responses, 2)
			for _, response := range responses {
				require.NotNil(t, response)
				require.NoError(t, response.Err())
				assert.NotEmpty(t, response.ID)
			}
			assert.NotEqual(t, responses[0].ID, responses[1].ID)
		})
	}
}

func TestIdempotencyExpires(t *testing.T) {
	queue := newTestQueue(t)
	producer := queue.newProducer(func(config *rq.ProducerConfig) {
		config.EnableIdempotency = true
		config.IdempotencyTTL = time.Second
	})
	message := rq.Publishing{Body: []byte("retry"), CorrelationID: "expiring"}
	firstID := queue.send(producer, message)

	var nextID string
	var sendErr error
	require.Eventually(t, func() bool {
		nextID, sendErr = producer.Send(queue.ctx, message)
		return sendErr == nil || !strings.HasPrefix(sendErr.Error(), "DUPFOUND ")
	}, testWaitTimeout, testPollInterval)

	require.NoError(t, sendErr)
	assert.NotEmpty(t, nextID)
	assert.NotEqual(t, firstID, nextID)
	queue.assertCounts(queueCounts{ready: 2})
}

func TestDeferredBatchDelivery(t *testing.T) {
	queue := newTestQueue(t)
	producer := queue.newProducer()
	messages := make([]rq.Publishing, 5)
	for i := range messages {
		messages[i] = rq.Publishing{Body: []byte{byte('a' + i)}, Delay: time.Millisecond}
	}

	responses := producer.BulkSend(queue.ctx, messages)
	require.Len(t, responses, len(messages))
	ids := make(map[string]bool)
	for _, response := range responses {
		require.NotNil(t, response)
		require.NoError(t, response.Err())
		require.NotEmpty(t, response.ID)
		assert.NotContains(t, ids, response.ID)
		ids[response.ID] = true
	}

	deferred, err := queue.manager.ListDeferredMessages(queue.ctx, queue.group, queue.name, 0, -1)
	require.NoError(t, err)
	require.Len(t, deferred, len(messages))
	for _, message := range deferred {
		require.NotNil(t, message.DeferredUntil)
		assert.EqualValues(t, 1, message.DeferredUntil.Unix()-message.SendTime.Unix())
	}

	consumer := queue.newConsumer()
	deliveries := consumer.Consume()
	var receivedBodies []string
	for range messages {
		delivery := receive(t, deliveries)
		receivedBodies = append(receivedBodies, string(delivery.Body))
		require.NoError(t, delivery.Ack())
	}
	assert.ElementsMatch(t, []string{"a", "b", "c", "d", "e"}, receivedBodies)
	queue.waitEmpty()
}

func TestRedeliveryAndDeliveryLimit(t *testing.T) {
	tests := []struct {
		name string
		nack bool
	}{
		{name: "nack", nack: true},
		{name: "ack timeout"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			queue := newTestQueue(t)
			producer := queue.newProducer()
			consumer := queue.newConsumer(func(config *rq.ConsumerConfig) {
				config.MaxDeliveryCount = 2
				if !test.nack {
					config.AckTimeout = 100 * time.Millisecond
				}
			})
			id := queue.send(producer, rq.Publishing{Body: []byte("retry me")})
			deliveries := consumer.Consume()

			for count := int64(1); count <= 2; count++ {
				delivery := receive(t, deliveries)
				assert.Equal(t, id, delivery.ID)
				assert.Equal(t, count, delivery.DeliveryCount)
				assert.Equal(t, "retry me", string(delivery.Body))
				expired := delivery
				expired.DeliveryTime = time.Now().Add(-time.Hour)
				assert.EqualError(t, expired.Ack(), "ack timeout exceeded ["+id+"]")
				assert.EqualError(t, expired.Nack(), "nack timeout exceeded ["+id+"]")
				if test.nack {
					require.NoError(t, delivery.Nack())
				}
			}

			queue.waitEmpty()
			consumer.Stop()
			_, open := <-deliveries
			assert.False(t, open, "delivery limit must not be exceeded")
		})
	}
}

func TestConsumerStopResumeAndClose(t *testing.T) {
	queue := newTestQueue(t)
	producer := queue.newProducer()
	consumer := queue.newConsumer(func(config *rq.ConsumerConfig) {
		config.AckBufferFlushThreshold = 100
		config.AckBufferFlushInterval = time.Hour
	})

	consumer.Stop()
	firstChannel := consumer.Consume()
	consumer.Stop()
	consumer.Stop()
	_, open := <-firstChannel
	assert.False(t, open)

	id := queue.send(producer, rq.Publishing{Body: []byte("after stop")})
	secondChannel := consumer.Consume()
	assert.NotEqual(t, firstChannel, secondChannel)

	delivery := receive(t, secondChannel)
	assert.Equal(t, id, delivery.ID)
	require.NoError(t, delivery.Ack())
	queue.assertCounts(queueCounts{unacked: 1})

	consumer.Close()
	consumer.Close()
	queue.assertCounts(queueCounts{})
	assert.Panics(t, func() { consumer.Consume() })
	assert.Panics(t, func() { _ = delivery.Ack() })
	assert.Panics(t, func() { _ = delivery.Nack() })
}

func TestDeferredPublishing(t *testing.T) {
	for _, mode := range publishingModes {
		t.Run(mode.name, func(t *testing.T) {
			queue := newTestQueue(t)
			producer := queue.newProducer(func(config *rq.ProducerConfig) {
				config.DeferredMaxTTL = 2 * time.Second
			})
			message := rq.Publishing{
				Body:          []byte("delayed"),
				Delay:         time.Hour,
				CorrelationID: "later",
				AppID:         "app",
				Headers:       rq.Headers{"key": {"value"}},
			}
			id := mode.send(t, queue.ctx, producer, message)

			deferred, err := queue.manager.ListDeferredMessages(queue.ctx, queue.group, queue.name, 0, -1)
			require.NoError(t, err)
			require.Len(t, deferred, 1)
			stored := deferred[0]
			assert.Equal(t, id, stored.ID)
			require.NotNil(t, stored.DeferredUntil)
			assert.EqualValues(t, 2, stored.DeferredUntil.Unix()-stored.SendTime.Unix())
			assert.Equal(t, message.Body, stored.Body)
			assert.Equal(t, message.CorrelationID, stored.CorrelationID)
			assert.Equal(t, message.AppID, stored.AppID)
			assert.Equal(t, message.Headers, stored.Headers)
			queue.assertCounts(queueCounts{deferred: 1})

			consumer := queue.newConsumer()
			delivery := receive(t, consumer.Consume())
			assert.False(t, time.Now().Before(*stored.DeferredUntil))
			assertDelivery(t, message, delivery)
			assert.True(t, delivery.SendTime.Equal(stored.SendTime))

			require.NoError(t, delivery.Ack())
			queue.waitEmpty()
		})
	}
}

func TestProducerRecreatesDeletedQueue(t *testing.T) {
	for _, mode := range publishingModes {
		t.Run(mode.name, func(t *testing.T) {
			queue := newTestQueue(t)
			producer := queue.newProducer()
			require.NoError(t, queue.manager.DeleteQueue(queue.ctx, queue.group, queue.name, false, false))

			mode.send(t, queue.ctx, producer, rq.Publishing{Body: []byte("after deletion")})
			queue.assertCounts(queueCounts{ready: 1})
		})
	}
}

func TestProducerCancelledContext(t *testing.T) {
	queue := newTestQueue(t)
	producer := queue.newProducer()
	ctx, cancel := context.WithCancel(queue.ctx)
	cancel()

	message := rq.Publishing{Body: []byte("cancelled")}
	id, err := producer.Send(ctx, message)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, id)

	responses := producer.BulkSend(ctx, []rq.Publishing{message, message})
	require.Len(t, responses, 2)
	for i, response := range responses {
		require.NotNil(t, response)
		assert.Equal(t, i, response.Index)
		assert.Empty(t, response.ID)
		assert.ErrorIs(t, response.Err(), context.Canceled)
	}
	queue.assertCounts(queueCounts{})
}

func TestManagerQueueLifecycle(t *testing.T) {
	queue := newTestQueue(t)
	manager := queue.manager

	exists, err := manager.GroupExists(queue.ctx, queue.group)
	require.NoError(t, err)
	assert.False(t, exists)

	for range 2 {
		require.NoError(t, manager.EnsureQueue(queue.ctx, queue.group, queue.name))
	}
	exists, err = manager.GroupExists(queue.ctx, queue.group)
	require.NoError(t, err)
	assert.True(t, exists)
	exists, err = manager.QueueExists(queue.ctx, queue.group, queue.name)
	require.NoError(t, err)
	assert.True(t, exists)

	info := queue.info()
	assert.Equal(t, queue.name, info.Name)
	assert.Equal(t, queue.group, info.Group)
	require.NotNil(t, info.Stream)
	assert.Len(t, info.Stream.ConsumerGroups, 1)
	queue.assertCounts(queueCounts{})

	producer := queue.newProducer()
	id := queue.send(producer, rq.Publishing{Body: []byte("keep me")})
	require.NoError(t, manager.EnsureQueue(queue.ctx, queue.group, queue.name))
	require.NoError(t, manager.DeleteQueue(queue.ctx, queue.group, queue.name, true, false))
	queue.assertCounts(queueCounts{ready: 1})

	deleted, err := manager.DeleteMessages(queue.ctx, queue.group, queue.name, id)
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)
	require.NoError(t, manager.DeleteQueue(queue.ctx, queue.group, queue.name, true, true))
	exists, err = manager.QueueExists(queue.ctx, queue.group, queue.name)
	require.NoError(t, err)
	assert.False(t, exists)

	producer = queue.newProducer()
	queue.send(producer, rq.Publishing{Body: []byte("later"), Delay: time.Hour})
	require.NoError(t, manager.EnsureQueue(queue.ctx, queue.group, "other"))
	require.NoError(t, manager.DeleteGroup(queue.ctx, queue.group))
	exists, err = manager.GroupExists(queue.ctx, queue.group)
	require.NoError(t, err)
	assert.False(t, exists)

	for _, name := range []string{queue.name, "other"} {
		exists, err := manager.QueueExists(queue.ctx, queue.group, name)
		require.NoError(t, err)
		assert.False(t, exists, "queue %q must be deleted with its group", name)
	}
	queue.newProducer()
	queue.assertCounts(queueCounts{})
}

func TestManagerQueueListingAndPagination(t *testing.T) {
	queue := newTestQueue(t)
	manager := queue.manager
	for _, name := range []string{"c", "a", "b"} {
		producer := queue.newProducer(func(config *rq.ProducerConfig) {
			config.Queue = name
		})
		queue.send(producer, rq.Publishing{Body: []byte(name)})
	}

	sortQueues := func(queues []*rq.QueueInfoShort) func(int, int) bool {
		return func(i, j int) bool { return queues[i].Name < queues[j].Name }
	}
	tests := []struct {
		name     string
		skip     int
		limit    int
		expected []string
	}{
		{name: "all", expected: []string{"a", "b", "c"}},
		{name: "page", skip: 1, limit: 1, expected: []string{"b"}},
		{name: "negative skip", skip: -1, limit: 2, expected: []string{"a", "b"}},
		{name: "unlimited", skip: 1, limit: -1, expected: []string{"b", "c"}},
		{name: "large limit", skip: 2, limit: 100, expected: []string{"c"}},
		{name: "past end", skip: 3, limit: 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			queues, total, err := manager.ListQueues(queue.ctx, queue.group, sortQueues, test.skip, test.limit)
			require.NoError(t, err)
			assert.Equal(t, 3, total)

			var names []string
			for _, info := range queues {
				require.NotNil(t, info)
				names = append(names, info.Name)
				assert.Equal(t, &rq.QueueInfoShort{
					Name:       info.Name,
					Group:      queue.group,
					TotalCount: 1,
					ReadyCount: 1,
				}, info)
			}
			assert.Equal(t, test.expected, names)
		})
	}

	minimal, total, err := manager.ListQueuesMinimal(queue.ctx, queue.group,
		func(queues []*rq.QueueInfoMinimal) func(int, int) bool {
			return func(i, j int) bool { return queues[i].Name < queues[j].Name }
		}, 1, 1)
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	assert.Equal(t, []*rq.QueueInfoMinimal{
		{Name: "b", Group: queue.group, TotalCount: 1},
	}, minimal)

	all, _, err := manager.ListQueuesAll(queue.ctx, nil, 0, 0)
	require.NoError(t, err)
	var ownQueues []string
	for _, info := range all {
		if info.Group == queue.group {
			ownQueues = append(ownQueues, info.Name)
		}
	}
	assert.ElementsMatch(t, []string{"a", "b", "c"}, ownQueues)

	groups, _, err := manager.ListGroups(queue.ctx, nil, 0, 0)
	require.NoError(t, err)
	var ownGroup *rq.GroupInfo
	for _, group := range groups {
		if group.Name == queue.group {
			ownGroup = group
			break
		}
	}
	require.NotNil(t, ownGroup)
	assert.Len(t, ownGroup.Queues, 3)

	groupsShort, _, err := manager.ListGroupsShort(queue.ctx, nil, 0, 0)
	require.NoError(t, err)
	var ownGroupShort *rq.GroupInfoShort
	for _, group := range groupsShort {
		if group.Name == queue.group {
			ownGroupShort = group
			break
		}
	}
	assert.Equal(t, &rq.GroupInfoShort{
		Name:        queue.group,
		QueuesCount: 3,
		TotalCount:  3,
		ReadyCount:  3,
	}, ownGroupShort)
}

func TestManagerMessageRangeAndDeletion(t *testing.T) {
	queue := newTestQueue(t)
	manager := queue.manager
	producer := queue.newProducer()
	var ids []string
	for _, body := range []string{"a", "b", "c"} {
		ids = append(ids, queue.send(producer, rq.Publishing{Body: []byte(body)}))
	}

	messages, err := manager.ListMessages(queue.ctx, queue.group, queue.name, ids[1], ids[2], 1)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	assert.Equal(t, ids[1], messages[0].ID)
	assert.Equal(t, "b", string(messages[0].Body))
	assert.Nil(t, messages[0].DeferredUntil)
	queue.assertCounts(queueCounts{ready: 3})

	deleted, err := manager.DeleteMessages(queue.ctx, queue.group, queue.name, ids[0], ids[2])
	require.NoError(t, err)
	assert.EqualValues(t, 2, deleted)

	deleted, err = manager.DeleteMessages(queue.ctx, queue.group, queue.name, ids[0])
	require.NoError(t, err)
	assert.Zero(t, deleted)

	deleted, err = manager.DeleteMessages(queue.ctx, queue.group, queue.name)
	require.NoError(t, err)
	assert.Zero(t, deleted)

	messages, err = manager.ListMessages(queue.ctx, queue.group, queue.name, "", "", 0)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	assert.Equal(t, ids[1], messages[0].ID)
}

func TestManagerDeferredMessageDeletion(t *testing.T) {
	queue := newTestQueue(t)
	manager := queue.manager
	producer := queue.newProducer()
	firstID := queue.send(producer, rq.Publishing{Body: []byte("a"), Delay: time.Hour})
	secondID := queue.send(producer, rq.Publishing{Body: []byte("b"), Delay: 2 * time.Hour})

	require.NoError(t, manager.DeleteQueue(queue.ctx, queue.group, queue.name, true, false))
	queue.assertCounts(queueCounts{deferred: 2})
	messages, err := manager.ListDeferredMessages(queue.ctx, queue.group, queue.name, 1, 1)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	assert.Equal(t, secondID, messages[0].ID)

	deleted, err := manager.DeleteDeferredMessages(queue.ctx, queue.group, queue.name, firstID, "invalid")
	var argument *rq.ArgumentError
	require.ErrorAs(t, err, &argument)
	assert.Equal(t, "ids", argument.ArgName)
	assert.Zero(t, deleted)
	queue.assertCounts(queueCounts{deferred: 2})

	deleted, err = manager.DeleteDeferredMessages(queue.ctx, queue.group, queue.name, firstID)
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)

	deleted, err = manager.DeleteDeferredMessages(queue.ctx, queue.group, queue.name, firstID)
	require.NoError(t, err)
	assert.Zero(t, deleted)

	messages, err = manager.ListDeferredMessages(queue.ctx, queue.group, queue.name, 0, -1)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	assert.Equal(t, secondID, messages[0].ID)
	queue.assertCounts(queueCounts{deferred: 1})
}

func TestManagerNotFoundErrors(t *testing.T) {
	tests := []struct {
		name        string
		groupExists bool
		expected    error
	}{
		{name: "group", expected: rq.ErrGroupNotFound},
		{name: "queue", groupExists: true, expected: rq.ErrQueueNotFound},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			queue := newTestQueue(t)
			manager := queue.manager
			if test.groupExists {
				require.NoError(t, manager.EnsureQueue(queue.ctx, queue.group, "other"))
			}

			checks := []struct {
				name string
				call func() error
			}{
				{"GetQueueInfo", func() error {
					_, err := manager.GetQueueInfo(queue.ctx, queue.group, queue.name)
					return err
				}},
				{"ListMessages", func() error {
					_, err := manager.ListMessages(queue.ctx, queue.group, queue.name, "", "", 0)
					return err
				}},
				{"ListDeferredMessages", func() error {
					_, err := manager.ListDeferredMessages(queue.ctx, queue.group, queue.name, 0, -1)
					return err
				}},
				{"DeleteQueue", func() error {
					return manager.DeleteQueue(queue.ctx, queue.group, queue.name, false, false)
				}},
				{"DeleteMessages", func() error {
					_, err := manager.DeleteMessages(queue.ctx, queue.group, queue.name, "1-0")
					return err
				}},
				{"DeleteDeferredMessages", func() error {
					_, err := manager.DeleteDeferredMessages(queue.ctx, queue.group, queue.name, "d.1-0")
					return err
				}},
				{"DeleteConsumers", func() error {
					_, err := manager.DeleteConsumers(queue.ctx, queue.group, queue.name, time.Second)
					return err
				}},
				{"ConformConsumerGroupID", func() error {
					_, err := manager.ConformConsumerGroupID(queue.ctx, queue.group, queue.name, time.Second)
					return err
				}},
			}

			for _, check := range checks {
				t.Run(check.name, func(t *testing.T) {
					assert.ErrorIs(t, check.call(), test.expected)
				})
			}

			if !test.groupExists {
				t.Run("ListQueues", func(t *testing.T) {
					_, _, err := manager.ListQueues(queue.ctx, queue.group, nil, 0, 0)
					assert.ErrorIs(t, err, rq.ErrGroupNotFound)
				})
				t.Run("ListQueuesMinimal", func(t *testing.T) {
					_, _, err := manager.ListQueuesMinimal(queue.ctx, queue.group, nil, 0, 0)
					assert.ErrorIs(t, err, rq.ErrGroupNotFound)
				})
				t.Run("DeleteGroup", func(t *testing.T) {
					assert.ErrorIs(t, manager.DeleteGroup(queue.ctx, queue.group), rq.ErrGroupNotFound)
				})
			}
		})
	}
}

func TestManagerUnusedQueueAndConsumerCleanup(t *testing.T) {
	queue := newTestQueue(t)
	manager := queue.manager
	producer := queue.newProducer()
	consumer := queue.newConsumer()
	queue.send(producer, rq.Publishing{Body: []byte("consume")})
	delivery := receive(t, consumer.Consume())
	require.NoError(t, delivery.Ack())
	queue.waitEmpty()
	consumer.Close()

	require.NoError(t, manager.DeleteQueue(queue.ctx, queue.group, queue.name, true, true))
	info := queue.info()
	require.NotNil(t, info.Stream)
	require.Len(t, info.Stream.ConsumerGroups, 1)
	consumers := info.Stream.ConsumerGroups[0].Consumers
	require.Len(t, consumers, 1)
	assert.Equal(t, consumer.Name(), consumers[0].Name)

	deleted, err := manager.DeleteConsumers(queue.ctx, queue.group, queue.name, time.Hour)
	require.NoError(t, err)
	assert.Zero(t, deleted)

	deleted, err = manager.DeleteConsumers(queue.ctx, queue.group, queue.name, 0)
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)
	require.NoError(t, manager.DeleteQueue(queue.ctx, queue.group, queue.name, true, true))
	exists, err := manager.QueueExists(queue.ctx, queue.group, queue.name)
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestQueueOverseerCleansIdleConsumers(t *testing.T) {
	queue := newTestQueue(t)
	producer := queue.newProducer()
	consumer := queue.newConsumer()
	queue.send(producer, rq.Publishing{Body: []byte("consume")})
	delivery := receive(t, consumer.Consume())
	require.NoError(t, delivery.Ack())
	queue.waitEmpty()
	consumer.Close()

	overseer, err := rq.NewQueueOverseer(rq.QueueOverseerConfig{
		Group:                   queue.group,
		Queue:                   queue.name,
		RedisClient:             queue.client,
		IdleConsumerTimeout:     time.Millisecond,
		DeleteConsumersInterval: testPollInterval,
	})
	require.NoError(t, err)
	t.Cleanup(overseer.Stop)
	overseer.Stop()
	overseer.Run()
	overseer.Run()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		info, err := queue.manager.GetQueueInfo(queue.ctx, queue.group, queue.name)
		require.NoError(collect, err)
		require.NotNil(collect, info)
		require.NotNil(collect, info.Stream)
		require.Len(collect, info.Stream.ConsumerGroups, 1)
		assert.Empty(collect, info.Stream.ConsumerGroups[0].Consumers)
	}, testWaitTimeout, testPollInterval)

	overseer.Stop()
	overseer.Stop()
	overseer.Run()
	overseer.Stop()
}

const (
	testWaitTimeout  = 5 * time.Second
	testPollInterval = 10 * time.Millisecond
)

type queueCounts struct {
	ready    int64
	unacked  int64
	deferred int64
}

type testQueue struct {
	t       *testing.T
	ctx     context.Context
	client  *redis.Client
	manager *rq.Manager
	group   string
	name    string
}

func newTestQueue(t *testing.T) *testQueue {
	t.Helper()
	if testing.Short() {
		t.Skip("Redis integration test")
	}

	address := os.Getenv("RQ_TEST_REDIS_ADDR")
	url := os.Getenv("RQ_TEST_REDIS_URL")
	if address == "" && url == "" {
		t.Skip("set RQ_TEST_REDIS_ADDR or RQ_TEST_REDIS_URL to run against Redis 6.2+")
	}

	options := &redis.Options{Addr: address}
	if url != "" {
		var err error
		options, err = redis.ParseURL(url)
		require.NoError(t, err)
	}
	options.Protocol = 2
	options.MaxRetries = -1
	options.DialTimeout = time.Second
	options.ReadTimeout = 2 * time.Second
	options.WriteTimeout = 2 * time.Second

	client := redis.NewClient(options)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	require.NoError(t, client.Ping(ctx).Err())

	manager, err := rq.NewManager(rq.ManagerConfig{RedisClient: client})
	require.NoError(t, err)
	queue := &testQueue{
		t:       t,
		ctx:     ctx,
		client:  client,
		manager: manager,
		group:   "rq_blackbox_" + uuid.NewString(),
		name:    "messages",
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testWaitTimeout)
		defer cancel()
		err := manager.DeleteGroup(ctx, queue.group)
		if !errors.Is(err, rq.ErrGroupNotFound) {
			assert.NoError(t, err, "clean up test group")
		}
	})
	return queue
}

func (q *testQueue) newProducer(configure ...func(*rq.ProducerConfig)) *rq.Producer {
	q.t.Helper()
	config := rq.ProducerConfig{
		Group:          q.group,
		Queue:          q.name,
		RedisClient:    q.client,
		IdempotencyTTL: 5 * time.Second,
	}
	for _, configure := range configure {
		configure(&config)
	}

	producer, err := rq.NewProducer(config)
	require.NoError(q.t, err)
	return producer
}

func (q *testQueue) newConsumer(configure ...func(*rq.ConsumerConfig)) *rq.Consumer {
	q.t.Helper()
	config := rq.ConsumerConfig{
		Group:                    q.group,
		Queue:                    q.name,
		Tag:                      "blackbox",
		RedisClient:              q.client,
		PrefetchCount:            16,
		ReadBlock:                20 * time.Millisecond,
		AckTimeout:               5 * time.Second,
		ClaimInterval:            20 * time.Millisecond,
		AckBufferFlushThreshold:  1,
		AckBufferFlushInterval:   testPollInterval,
		NackBufferFlushThreshold: 1,
		NackBufferFlushInterval:  testPollInterval,
		DeferredCheckInterval:    20 * time.Millisecond,
		DeferredFrameSize:        2,
	}
	for _, configure := range configure {
		configure(&config)
	}

	consumer, err := rq.NewConsumer(config)
	require.NoError(q.t, err)
	q.t.Cleanup(consumer.Close)
	return consumer
}

func (q *testQueue) info() *rq.QueueInfo {
	q.t.Helper()
	info, err := q.manager.GetQueueInfo(q.ctx, q.group, q.name)
	require.NoError(q.t, err)
	require.NotNil(q.t, info)
	return info
}

func (q *testQueue) assertCounts(expected queueCounts) {
	q.t.Helper()
	info := q.info()
	assert.Equal(q.t, expected.ready+expected.unacked, info.TotalCount, "total messages")
	assert.Equal(q.t, expected.ready, info.ReadyCount, "ready messages")
	assert.Equal(q.t, expected.unacked, info.UnackedCount, "unacknowledged messages")
	assert.Equal(q.t, expected.deferred, info.DeferredCount, "deferred messages")
}

func (q *testQueue) waitEmpty() {
	q.t.Helper()
	require.EventuallyWithT(q.t, func(collect *assert.CollectT) {
		info, err := q.manager.GetQueueInfo(q.ctx, q.group, q.name)
		require.NoError(collect, err)
		require.NotNil(collect, info)
		assert.Zero(collect, info.TotalCount, "total messages")
		assert.Zero(collect, info.UnackedCount, "unacknowledged messages")
		assert.Zero(collect, info.DeferredCount, "deferred messages")
	}, testWaitTimeout, testPollInterval)
}

func (q *testQueue) send(producer *rq.Producer, message rq.Publishing) string {
	q.t.Helper()
	return send(q.t, q.ctx, producer, message)
}

func send(t *testing.T, ctx context.Context, producer *rq.Producer, message rq.Publishing) string {
	t.Helper()
	id, err := producer.Send(ctx, message)
	require.NoError(t, err)
	require.NotEmpty(t, id)
	return id
}

func bulkSendOne(t *testing.T, ctx context.Context, producer *rq.Producer, message rq.Publishing) string {
	t.Helper()
	responses := producer.BulkSend(ctx, []rq.Publishing{message})
	require.Len(t, responses, 1)
	require.NotNil(t, responses[0])
	require.NoError(t, responses[0].Err())
	require.NotEmpty(t, responses[0].ID)
	return responses[0].ID
}

var publishingModes = []struct {
	name string
	send func(*testing.T, context.Context, *rq.Producer, rq.Publishing) string
}{
	{name: "Send", send: send},
	{name: "BulkSend", send: bulkSendOne},
}

func receive(t *testing.T, deliveries <-chan rq.Delivery) rq.Delivery {
	t.Helper()
	timer := time.NewTimer(testWaitTimeout)
	defer timer.Stop()

	select {
	case delivery, open := <-deliveries:
		require.True(t, open, "delivery channel closed unexpectedly")
		return delivery
	case <-timer.C:
		require.FailNow(t, "timed out waiting for delivery")
		return rq.Delivery{}
	}
}

func assertDelivery(t *testing.T, expected rq.Publishing, actual rq.Delivery) {
	t.Helper()
	assert.Equal(t, expected.Body, actual.Body)
	assert.Equal(t, expected.AppID, actual.AppID)
	assert.Equal(t, expected.CorrelationID, actual.CorrelationID)
	assert.Equal(t, expected.Headers, actual.Headers)
}

// These adapters exercise only the exported administrative API.
func managerQueueOperations(m *rq.Manager) map[string]func(context.Context, string, string) error {
	return map[string]func(context.Context, string, string) error{
		"EnsureQueue": m.EnsureQueue,
		"GetQueueInfo": func(ctx context.Context, g, q string) error {
			_, err := m.GetQueueInfo(ctx, g, q)
			return err
		},
		"ListMessages": func(ctx context.Context, g, q string) error {
			_, err := m.ListMessages(ctx, g, q, "", "", 0)
			return err
		},
		"ListDeferredMessages": func(ctx context.Context, g, q string) error {
			_, err := m.ListDeferredMessages(ctx, g, q, 0, -1)
			return err
		},
		"DeleteQueue": func(ctx context.Context, g, q string) error {
			return m.DeleteQueue(ctx, g, q, false, false)
		},
		"DeleteMessages": func(ctx context.Context, g, q string) error {
			_, err := m.DeleteMessages(ctx, g, q, "1-0")
			return err
		},
		"DeleteDeferredMessages": func(ctx context.Context, g, q string) error {
			_, err := m.DeleteDeferredMessages(ctx, g, q, "d.1-0")
			return err
		},
		"DeleteConsumers": func(ctx context.Context, g, q string) error {
			_, err := m.DeleteConsumers(ctx, g, q, time.Second)
			return err
		},
		"ConformConsumerGroupID": func(ctx context.Context, g, q string) error {
			_, err := m.ConformConsumerGroupID(ctx, g, q, time.Second)
			return err
		},
	}
}

func managerGroupOperations(m *rq.Manager) map[string]func(context.Context, string) error {
	return map[string]func(context.Context, string) error{
		"DeleteGroup": m.DeleteGroup,
		"ListQueues": func(ctx context.Context, g string) error {
			_, _, err := m.ListQueues(ctx, g, nil, 0, 0)
			return err
		},
		"ListQueuesMinimal": func(ctx context.Context, g string) error {
			_, _, err := m.ListQueuesMinimal(ctx, g, nil, 0, 0)
			return err
		},
	}
}

func TestManagerRejectsMissingNames(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "localhost:0"})
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	manager, err := rq.NewManager(rq.ManagerConfig{RedisClient: client})
	require.NoError(t, err)
	ctx := context.Background()
	for name, call := range managerQueueOperations(manager) {
		t.Run(name, func(t *testing.T) {
			assert.PanicsWithValue(t, "rq: group is not specified", func() { _ = call(ctx, "", "queue") })
			assert.PanicsWithValue(t, "rq: queue is not specified", func() { _ = call(ctx, "group", "") })
		})
	}
	for name, call := range managerGroupOperations(manager) {
		t.Run(name, func(t *testing.T) {
			assert.PanicsWithValue(t, "rq: group is not specified", func() { _ = call(ctx, "") })
		})
	}
}

func TestManagerCancelledOperations(t *testing.T) {
	queue := newTestQueue(t)
	producer := queue.newProducer()
	queue.send(producer, rq.Publishing{Body: []byte("preserve")})
	ctx, cancel := context.WithCancel(queue.ctx)
	cancel()
	for name, call := range managerQueueOperations(queue.manager) {
		t.Run(name, func(t *testing.T) {
			assert.ErrorIs(t, call(ctx, queue.group, queue.name), context.Canceled)
		})
	}
	for name, call := range managerGroupOperations(queue.manager) {
		t.Run(name, func(t *testing.T) {
			assert.ErrorIs(t, call(ctx, queue.group), context.Canceled)
		})
	}
	m := queue.manager
	_, _, err := m.ListGroups(ctx, nil, 0, 0)
	assert.ErrorIs(t, err, context.Canceled)
	_, _, err = m.ListGroupsShort(ctx, nil, 0, 0)
	assert.ErrorIs(t, err, context.Canceled)
	_, _, err = m.ListQueuesAll(ctx, nil, 0, 0)
	assert.ErrorIs(t, err, context.Canceled)
	_, _, err = m.HealQueues(ctx)
	assert.ErrorIs(t, err, context.Canceled)
	_, err = m.QueueExists(ctx, queue.group, queue.name)
	assert.ErrorIs(t, err, context.Canceled)
	queue.assertCounts(queueCounts{ready: 1})
}

func TestConstructorsReportClosedRedis(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "localhost:0"})
	require.NoError(t, client.Close())
	producer, err := rq.NewProducer(rq.ProducerConfig{RedisClient: client, Group: "g", Queue: "q"})
	assert.ErrorIs(t, err, redis.ErrClosed)
	assert.Nil(t, producer)
	overseer, err := rq.NewQueueOverseer(rq.QueueOverseerConfig{RedisClient: client, Group: "g", Queue: "q"})
	assert.ErrorIs(t, err, redis.ErrClosed)
	assert.Nil(t, overseer)
}

func TestHealHealthyQueuesPreservesMessages(t *testing.T) {
	queue := newTestQueue(t)
	for _, name := range []string{"plain", "jobs.with.dots", "jobs.{shared}.priority"} {
		producer := queue.newProducer(func(config *rq.ProducerConfig) {
			config.Queue = name
			config.EnableIdempotency = true
		})
		queue.send(producer, rq.Publishing{Body: []byte(name), CorrelationID: "request"})
	}
	// Healing is global; assert only on this test's uniquely named group.
	healed, _, err := queue.manager.HealQueues(queue.ctx)
	require.NoError(t, err)
	for _, name := range []string{"plain", "jobs.with.dots", "jobs.{shared}.priority"} {
		assert.NotContains(t, healed, queue.group+"."+name)
		messages, err := queue.manager.ListMessages(queue.ctx, queue.group, name, "", "", 0)
		require.NoError(t, err)
		require.Len(t, messages, 1)
		assert.Equal(t, name, string(messages[0].Body))
	}
}

func TestManagerSortedGlobalListings(t *testing.T) {
	queue := newTestQueue(t)
	queue.newProducer()
	other := newTestQueue(t)
	other.newProducer()
	m := queue.manager
	allGroups, _, err := m.ListGroups(queue.ctx, nil, 0, 0)
	require.NoError(t, err)
	slices.SortFunc(allGroups, func(a, b *rq.GroupInfo) int { return cmp.Compare(a.Name, b.Name) })
	groups, total, err := m.ListGroups(queue.ctx, func(items []*rq.GroupInfo) func(int, int) bool {
		return func(i, j int) bool { return items[i].Name < items[j].Name }
	}, 0, 1)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	assert.Equal(t, len(allGroups), total)
	assert.Equal(t, allGroups[0].Name, groups[0].Name)
	short, shortTotal, err := m.ListGroupsShort(queue.ctx, func(items []*rq.GroupInfoShort) func(int, int) bool {
		return func(i, j int) bool { return items[i].Name < items[j].Name }
	}, 0, 1)
	require.NoError(t, err)
	require.Len(t, short, 1)
	assert.Equal(t, total, shortTotal)
	assert.Equal(t, groups[0].Name, short[0].Name)
	allQueues, _, err := m.ListQueuesAll(queue.ctx, nil, 0, 0)
	require.NoError(t, err)
	slices.SortFunc(allQueues, func(a, b *rq.QueueInfoShort) int {
		if order := cmp.Compare(a.Group, b.Group); order != 0 {
			return order
		}
		return cmp.Compare(a.Name, b.Name)
	})
	queues, total, err := m.ListQueuesAll(queue.ctx, func(items []*rq.QueueInfoShort) func(int, int) bool {
		return func(i, j int) bool {
			if items[i].Group != items[j].Group {
				return items[i].Group < items[j].Group
			}
			return items[i].Name < items[j].Name
		}
	}, 0, 1)
	require.NoError(t, err)
	require.Len(t, queues, 1)
	assert.Equal(t, len(allQueues), total)
	assert.Equal(t, allQueues[:1], queues)
}

type recordedAlert struct {
	severity rq.AlertSeverity
	message  string
}

type recordingAlerter struct {
	mu     sync.Mutex
	alerts []recordedAlert
}

func (a *recordingAlerter) Alert(severity rq.AlertSeverity, message string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.alerts = append(a.alerts, recordedAlert{severity, message})
}

func (a *recordingAlerter) count(severity rq.AlertSeverity, contains string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	count := 0
	for _, alert := range a.alerts {
		if alert.severity == severity && strings.Contains(alert.message, contains) {
			count++
		}
	}
	return count
}

func TestGlobalOverseerLifecycleAndErrors(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "localhost:0"})
	require.NoError(t, client.Close())
	alerts := &recordingAlerter{}
	overseer, err := rq.NewGlobalOverseer(rq.GlobalOverseerConfig{
		RedisClient: client, HealQueuesInterval: testPollInterval, Alerter: alerts,
	})
	require.NoError(t, err)
	t.Cleanup(overseer.Stop)
	overseer.Stop()
	overseer.Run()
	overseer.Run()
	require.Eventually(t, func() bool {
		return alerts.count(rq.SeverityError, redis.ErrClosed.Error()) >= 2
	}, testWaitTimeout, testPollInterval)
	overseer.Stop()
	overseer.Stop()
	previous := alerts.count(rq.SeverityError, redis.ErrClosed.Error())
	overseer.Run()
	require.Eventually(t, func() bool {
		return alerts.count(rq.SeverityError, redis.ErrClosed.Error()) > previous
	}, testWaitTimeout, testPollInterval)
	overseer.Stop()
}

func TestConsumerCreatesQueueOnFirstConsume(t *testing.T) {
	queue := newTestQueue(t)
	consumer := queue.newConsumer()
	deliveries := consumer.Consume()
	require.Eventually(t, func() bool {
		exists, err := queue.manager.QueueExists(queue.ctx, queue.group, queue.name)
		return err == nil && exists
	}, testWaitTimeout, testPollInterval)
	producer := queue.newProducer()
	id := queue.send(producer, rq.Publishing{Body: []byte("new queue")})
	delivery := receive(t, deliveries)
	assert.Equal(t, id, delivery.ID)
	require.NoError(t, delivery.Ack())
	queue.waitEmpty()
}

func TestConsumerCloseReturnsBufferedMessages(t *testing.T) {
	queue := newTestQueue(t)
	producer := queue.newProducer()
	consumer := queue.newConsumer(func(config *rq.ConsumerConfig) {
		config.PrefetchCount = 2
		config.GracefulStopPeriod = 20 * time.Millisecond
		config.ClaimInterval = time.Hour
	})
	want := make(map[string]string)
	for _, body := range []string{"a", "b", "c", "d", "e", "f"} {
		want[queue.send(producer, rq.Publishing{Body: []byte(body)})] = body
	}
	deliveries := consumer.Consume()
	// Fill the public channel and let the reader block on its next batch.
	require.Eventually(t, func() bool {
		info, err := queue.manager.GetQueueInfo(queue.ctx, queue.group, queue.name)
		return err == nil && len(deliveries) == 2 && info.UnackedCount >= 4
	}, testWaitTimeout, testPollInterval)
	consumer.Close()
	_, open := <-deliveries
	assert.False(t, open, "Close must drain and close the delivery channel")

	replacement := queue.newConsumer()
	next := replacement.Consume()
	seen := make(map[string]bool)
	for range want {
		delivery := receive(t, next)
		require.Contains(t, want, delivery.ID)
		assert.Equal(t, want[delivery.ID], string(delivery.Body))
		assert.False(t, seen[delivery.ID], "duplicate delivery")
		seen[delivery.ID] = true
		require.NoError(t, delivery.Ack())
	}
	queue.waitEmpty()
}

func TestConsumerReportsRedeliveryAndLimit(t *testing.T) {
	queue := newTestQueue(t)
	alerts := &recordingAlerter{}
	consumer := queue.newConsumer(func(config *rq.ConsumerConfig) {
		config.Alerter = alerts
		config.MaxDeliveryCount = 2
	})
	id := queue.send(queue.newProducer(), rq.Publishing{Body: []byte("retry")})
	deliveries := consumer.Consume()
	for count := int64(1); count <= 2; count++ {
		delivery := receive(t, deliveries)
		assert.Equal(t, id, delivery.ID)
		assert.Equal(t, count, delivery.DeliveryCount)
		require.NoError(t, delivery.Nack())
	}
	queue.waitEmpty()
	require.Eventually(t, func() bool {
		return alerts.count(rq.SeverityInfo, "messages redelivered") > 0 &&
			alerts.count(rq.SeverityWarn, "delivery count exceeded") > 0
	}, testWaitTimeout, testPollInterval)
}
