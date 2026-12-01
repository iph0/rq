package rq

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	defaultDeferredMaxTTL = time.Hour * 24 * 30 // 30 days
	defaultIdempotencyTTL = time.Hour * 24 * 3  // 3 days
	extraDeferredMaxTTL   = 3600
)

// Producer type represents producer instance.
type Producer struct {
	config     *ProducerConfig
	mgr        *Manager
	rdb        redis.UniversalClient
	streamPref string
}

// ProducerConfig type represents producer config.
type ProducerConfig struct {
	Queue             string
	Group             string
	EnableIdempotency bool
	IdempotencyTTL    time.Duration
	DeferredMaxTTL    time.Duration
	RedisClient       redis.UniversalClient
}

type Publishing struct {
	Priority      int           `json:"priority"`
	CorrelationID string        `json:"correlation_id,omitempty"`
	AppID         string        `json:"app_id,omitempty"`
	Headers       Headers       `json:"headers,omitempty"`
	Delay         time.Duration `json:"delay,omitempty"`
	Body          []byte        `json:"body"`
}

type SendResponse struct {
	Index int
	ID    string

	err error
}

type extraPublishingParams struct {
	Now               time.Time `json:"now"`
	NowEpoch          int64     `json:"now_epoch,omitempty"`
	EnableIdempotency bool      `json:"enable_idempotency"`
	IdempotencyTTL    int       `json:"idempotency_ttl"`
	Delay             int       `json:"delay,omitempty"`
	DeferredMaxTTL    int       `json:"deferred_max_ttl,omitempty"`
}

// NewProducer method creates new producer instance.
func NewProducer(config ProducerConfig) (*Producer, error) {
	if config.Queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	if config.Group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if config.RedisClient == nil {
		panic(fmt.Sprintf("%s: redis client is not specified", errPref))
	}

	if config.IdempotencyTTL == 0 {
		config.IdempotencyTTL = defaultIdempotencyTTL
	}

	if config.DeferredMaxTTL == 0 {
		config.DeferredMaxTTL = defaultDeferredMaxTTL
	} else if config.DeferredMaxTTL < time.Second {
		panic(fmt.Sprintf("%s: DeferredMaxTTL must be greater than or equal to 1s",
			errPref))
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

	return &Producer{
		config:     &config,
		mgr:        mgr,
		rdb:        config.RedisClient,
		streamPref: getStreamPref(config.Group, config.Queue),
	}, nil
}

// Send method sends message into stream and returns its ID
func (p *Producer) Send(ctx context.Context, msg Publishing) (string, error) {
	err := msg.Validate()

	if err != nil {
		return "", err
	}

	msgVals, err := msg.Slice()

	if err != nil {
		return "", err
	}

	keys := []string{p.streamPref}
	now := time.Now().UTC()

	extraParams := extraPublishingParams{
		Now:               now,
		EnableIdempotency: p.config.EnableIdempotency,
		IdempotencyTTL:    int(p.config.IdempotencyTTL / time.Second),
	}

	if msg.Delay > 0 {
		if msg.Delay < time.Second {
			msg.Delay = time.Second
		} else if msg.Delay > p.config.DeferredMaxTTL {
			msg.Delay = p.config.DeferredMaxTTL
		}

		extraParams.NowEpoch = now.Unix()
		extraParams.DeferredMaxTTL = int(p.config.DeferredMaxTTL/time.Second) +
			extraDeferredMaxTTL
		extraParams.Delay = int(msg.Delay / time.Second)
	}

	extraParamsBytes, err := json.Marshal(extraParams)

	if err != nil {
		return "", err
	}

	args := []any{string(extraParamsBytes)}
	args = append(args, msgVals...)

	var id string

	for {
		var err error
		id, err = luaScripts["SendMessage"].Run(ctx, p.rdb, keys, args...).Text()

		if err != nil {
			if err == redis.Nil {
				mgrErr := p.mgr.ensureQueue(ctx, p.config.Group, p.config.Queue)

				if mgrErr != nil {
					return "", mgrErr
				}

				continue
			}

			return "", err
		}

		break
	}

	return id, nil
}

// BulkSend method sends messages into stream in bulk and returns their IDs
func (p *Producer) BulkSend(ctx context.Context, msgs []Publishing) []*SendResponse {
	pipe := p.rdb.Pipeline()
	cmdMap := make(map[int]*redis.Cmd)
	resps := make([]*SendResponse, len(msgs))

	keys := []string{p.streamPref}
	now := time.Now().UTC()
	nowEpoch := now.Unix()
	dfrMaxTTL := int(p.config.DeferredMaxTTL/time.Second) + extraDeferredMaxTTL
	idmpTTL := int(p.config.IdempotencyTTL / time.Second)

	for i, msg := range msgs {
		err := msg.Validate()

		if err != nil {
			resps[i] = NewSendResponse(i, "", err)
			continue
		}

		msgVals, err := msg.Slice()

		if err != nil {
			resps[i] = NewSendResponse(i, "", err)
			continue
		}

		extraParams := extraPublishingParams{
			Now:               now,
			EnableIdempotency: p.config.EnableIdempotency,
			IdempotencyTTL:    idmpTTL,
		}

		if msg.Delay > 0 {
			if msg.Delay < time.Second {
				msg.Delay = time.Second
			} else if msg.Delay > p.config.DeferredMaxTTL {
				msg.Delay = p.config.DeferredMaxTTL
			}

			extraParams.NowEpoch = nowEpoch
			extraParams.DeferredMaxTTL = dfrMaxTTL
			extraParams.Delay = int(msg.Delay / time.Second)
		}

		extraParamsBytes, err := json.Marshal(extraParams)

		if err != nil {
			resps[i] = NewSendResponse(i, "", err)
			continue
		}

		args := []any{string(extraParamsBytes)}
		args = append(args, msgVals...)

		cmdMap[i] = luaScripts["SendMessage"].EvalSha(ctx, pipe, keys, args...)
	}

	for len(cmdMap) > 0 {
		pipe.Exec(ctx)
		queueEnsured := false

		for i, cmd := range cmdMap {
			if cmd.Err() != nil {
				err := cmd.Err()

				if strings.HasPrefix(err.Error(), "NOSCRIPT ") {
					args := cmd.Args()
					hash, ok := args[1].(string)

					if !ok {
						er := fmt.Errorf("%s: Redis command argument has unexpected value"+
							" type %T", errPref, args[1])

						resps[i] = NewSendResponse(i, "", er)
						delete(cmdMap, i)

						continue
					}

					args[0] = "eval"
					args[1] = luaScriptSrcs[hash]

					cmdMap[i] = pipe.Do(ctx, args...)

					continue
				} else if err == redis.Nil {
					if !queueEnsured {
						er := p.mgr.ensureQueue(ctx, p.config.Group, p.config.Queue)

						if er != nil {
							resps[i] = NewSendResponse(i, "", er)
							delete(cmdMap, i)

							continue
						}

						queueEnsured = true
					}

					pipe.Process(ctx, cmd)

					continue
				}

				resps[i] = NewSendResponse(i, "", err)
				delete(cmdMap, i)

				continue
			}

			id, err := cmd.Text()

			if err != nil {
				resps[i] = NewSendResponse(i, "", err)
				delete(cmdMap, i)

				continue
			}

			resps[i] = NewSendResponse(i, id, nil)
			delete(cmdMap, i)
		}
	}

	return resps
}

func (p *Publishing) Validate() error {
	errs := []FieldError{}

	if p.Priority > PriorityLowest || p.Priority < PriorityHighest {
		errs = append(errs,
			FieldError{
				FieldName: "Priority",
				Message: fmt.Sprintf("message priority must be between %d and %d",
					PriorityHighest, PriorityLowest),
			},
		)
	}

	if len(p.Body) == 0 {
		errs = append(errs,
			FieldError{
				FieldName: "Body",
				Message:   "message body is not specified",
			},
		)
	}

	if len(errs) > 0 {
		return &ValidationErrors{
			FieldErrs: errs,
		}
	}

	return nil
}

func (p *Publishing) Slice() ([]any, error) {
	s := make([]any, 0, 10)
	s = append(s, "priority", p.Priority)

	if p.CorrelationID != "" {
		s = append(s, "correlation_id", p.CorrelationID)
	}

	if p.AppID != "" {
		s = append(s, "app_id", p.AppID)
	}

	if len(p.Headers) > 0 {
		headersBytes, err := json.Marshal(p.Headers)

		if err != nil {
			return nil, err
		}

		s = append(s, "headers", string(headersBytes))
	}

	s = append(s, "body", p.Body)

	return s, nil
}

func NewSendResponse(i int, id string, err error) *SendResponse {
	resp := &SendResponse{
		Index: i,
		ID:    id,

		err: err,
	}

	return resp
}

func (r *SendResponse) Err() error {
	return r.err
}
