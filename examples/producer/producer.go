package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"git.aqq.me/go/rq"
	"github.com/go-redis/redis/v8"
)

func init() {
	log.SetFlags(0)
}

func main() {
	rdb := redis.NewUniversalClient(
		&redis.UniversalOptions{
			Addrs:           []string{"localhost:7001", "localhost:7002"},
			MaxRetries:      3,
			MinRetryBackoff: 1000 * time.Millisecond,
			MaxRetryBackoff: 5000 * time.Millisecond,
			ReadTimeout:     5 * time.Second,
		},
	)

	groupName := "example_group"
	queueName := "example_queue"

	producer, err := rq.NewProducer(
		rq.ProducerConfig{
			Group:             groupName,
			Queue:             queueName,
			RedisClient:       rdb,
			EnableIdempotency: true,
		},
	)

	if err != nil {
		log.Fatal(err)
	}

	stop := make(chan struct{})
	listenSignal(stop)

	rand.Seed(time.Now().UnixNano())
	ctx := context.Background()
	ticker := time.NewTicker(time.Second)
	num := 1

LOOP:
	for {
		select {
		case <-stop:
			ticker.Stop()
			break LOOP
		case <-ticker.C:
			msgsCount := 6
			msgs := make([]rq.Publishing, msgsCount)

			for i := 0; i < msgsCount; i++ {
				msg, err := buildPublishing(num)

				if err != nil {
					fmt.Printf("ERROR sending failed: %s\n", err)
					continue
				}

				num++

				if i > 4 {
					msg.Delay = 5 * time.Second
				}

				msgs[i] = *msg
			}

			resps := producer.BulkSend(ctx, msgs)

			for _, resp := range resps {
				if resp.Err() != nil {
					fmt.Printf("ERROR sending failed: %s\n", resp.Err())
					continue
				}

				fmt.Printf("Message sent: %s\n", resp.ID)
			}
		}
	}
}

func buildPublishing(num int) (*rq.Publishing, error) {
	pr := rand.Intn(int(rq.PriorityLowest) + 1)
	now := time.Now().UTC()
	corrID := fmt.Sprintf("%d-%s", now.Unix(), strconv.Itoa(num))

	headers := make(rq.Headers)
	headers.Set("foo", "foo_val1")
	headers.Add("bar", "bar_val1")
	headers.Add("bar", "bar_val2")

	body := map[string]any{"foo" + corrID: "bar" + corrID}
	bodyBytes, err := json.Marshal(body)

	if err != nil {
		fmt.Printf("ERROR sending failed: %s\n", err)
		return nil, err
	}

	return &rq.Publishing{
		Priority:      pr,
		Headers:       headers,
		CorrelationID: corrID,
		AppID:         "example",
		Body:          bodyBytes,
	}, nil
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
