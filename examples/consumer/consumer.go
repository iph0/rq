package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/iph0/rq"
	"github.com/redis/go-redis/v9"
)

type alerter struct{}

func init() {
	log.SetFlags(0)
}

func main() {
	rdb := redis.NewUniversalClient(
		&redis.UniversalOptions{
			Addrs:           []string{"localhost:6379"},
			MaxRetries:      3,
			MinRetryBackoff: 1000 * time.Millisecond,
			MaxRetryBackoff: 5000 * time.Millisecond,
			ReadTimeout:     5 * time.Second,
		},
	)

	groupName := "example_group"
	queueName := "example_queue"

	consumer, err := rq.NewConsumer(
		rq.ConsumerConfig{
			Group:            groupName,
			Queue:            queueName,
			Tag:              "example",
			RedisClient:      rdb,
			AckTimeout:       30000 * time.Millisecond,
			MaxDeliveryCount: 3,
			Alerter:          &alerter{},
		},
	)

	if err != nil {
		log.Fatal(err)
	}

	queueOvr, err := rq.NewQueueOverseer(
		rq.QueueOverseerConfig{
			Group:                   groupName,
			Queue:                   queueName,
			RedisClient:             rdb,
			DeleteConsumersInterval: 10000 * time.Millisecond,
			IdleConsumerTimeout:     300000 * time.Millisecond,
			ConsumerGroupMaxAdvance: 120000 * time.Millisecond,
			Alerter:                 &alerter{},
		},
	)

	if err != nil {
		log.Fatal(err)
	}

	globOvr, err := rq.NewGlobalOverseer(
		rq.GlobalOverseerConfig{
			RedisClient:        rdb,
			HealQueuesInterval: 60 * time.Second,
			Alerter:            &alerter{},
		},
	)

	if err != nil {
		log.Fatal(err)
	}

	manager, err := rq.NewManager(
		rq.ManagerConfig{
			RedisClient: rdb,
		},
	)

	if err != nil {
		log.Fatal(err)
	}

	stop := make(chan struct{})
	listenSignal(stop)

	queueOvr.Run()
	globOvr.Run()
	msgs := consumer.Consume()

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()

		for msg := range msgs {
			msgStr, err := json.Marshal(msg)

			if err != nil {
				fmt.Printf("ERROR: %s\n", err)
				continue
			}

			body := make(map[string]any)
			err = json.Unmarshal(msg.Body, &body)

			if err != nil {
				fmt.Printf("ERROR: %s [%+v]\n", err, string(msg.Body))
				continue
			}

			err = msg.Ack()

			if err != nil {
				fmt.Printf("ERROR: %s\n", err)
				continue
			}

			fmt.Printf("Message consumed: %s\n", string(msgStr))
			fmt.Printf("Message body parsed: %+v\n", body)
		}
	}()

	wg.Add(1)

	go func() {
		defer wg.Done()

		<-stop
		consumer.Stop()
	}()

	wg.Wait()
	consumer.Close()
	queueOvr.Stop()
	globOvr.Stop()

	ctx := context.Background()
	err = manager.DeleteQueue(ctx, groupName, queueName, true, false)

	if err != nil {
		log.Fatal(err)
	}
}

func listenSignal(stop chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)

	var sigSent bool

	go func() {
		for s := range signals {
			fmt.Println("Got signal:", s)

			if !sigSent {
				close(stop)
				sigSent = true

				break
			}
		}
	}()
}

func (n *alerter) Alert(severity rq.AlertSeverity, msg string) {
	switch severity {
	case rq.SeverityError:
		log.Printf("ERROR: %s\n", msg)
	case rq.SeverityWarn:
		log.Printf("WARN: %s\n", msg)
	default:
		log.Printf("%s\n", msg)
	}
}
