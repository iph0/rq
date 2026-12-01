package rq

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisNS constant determines namespace for all keys set by module.
const RedisNS = "rq"

const (
	consumerGroup     = "generic"
	priorityCount     = 5
	balancerBaseLimit = 100
	errPref           = "rq"
)

const (
	consumerStateIdle uint32 = iota
	consumerStateConsuming
	consumerStateCancelling
	consumerStateClosing
	consumerStateClosed
)

const (
	overseerStateIdle uint32 = iota
	overseerStateRunning
	overseerStateStopping
)

// Highest: 1 * 0.5
// High:    0.5 * 0.6
// Normal:  0.2 * 0.7
// Low:     0.06 * 0.8
// Lowest:  0.06 * 0.2
var priorityRatios = []float64{0.5, 0.3, 0.14, 0.048, 0.012}

const (
	// PriorityHighest is highest message priority.
	PriorityHighest = iota

	// PriorityHigh is high message priority.
	PriorityHigh

	// PriorityNormal is normal message priority.
	PriorityNormal

	// PriorityLow is low message priority.
	PriorityLow

	// PriorityLowest is lowest message priority.
	PriorityLowest
)

// AlertSeverity type represents log level enum
type AlertSeverity uint32

const (
	// SeverityError is used for errors.
	SeverityError AlertSeverity = iota

	// SeverityWarn is used for warnings.
	SeverityWarn

	// SeverityInfo is used informational messages.
	SeverityInfo
)

var hashTagRe = regexp.MustCompile(`\{(.+?)\}`)

// Headers type represents message headers.
type Headers map[string][]string

// Alerter is the interface for notifications.
type Alerter interface {
	Alert(severity AlertSeverity, msg string)
}

// ValidationErrors type represents validation errors.
type ValidationErrors struct {
	FieldErrs []FieldError
}

// FieldError type represents field error.
type FieldError struct {
	FieldName string
	Message   string
}

// ArgumentError type represents argument error.
type ArgumentError struct {
	ArgName string
	Message string
}

type baseMessage struct {
	ID            string    `json:"id"`
	Priority      int       `json:"priority"`
	CorrelationID string    `json:"correlation_id,omitempty"`
	AppID         string    `json:"app_id,omitempty"`
	Headers       Headers   `json:"headers,omitempty"`
	Body          []byte    `json:"body"`
	SendTime      time.Time `json:"send_time"`
}

func newBaseMessage(msgRaw redis.XMessage) (baseMessage, error) {
	msg := baseMessage{}

	for key, iVal := range msgRaw.Values {
		switch key {
		case "priority":
			prStr, ok := iVal.(string)

			if !ok {
				return baseMessage{},
					fmt.Errorf("%s: priority has unexpected value type: %T",
						errPref, iVal)
			}

			pr, err := strconv.Atoi(prStr)

			if err != nil {
				return baseMessage{}, fmt.Errorf("%s: invalid priority specified: %s",
					errPref, err)
			}

			msg.Priority = pr
		case "headers":
			headersStr, ok := iVal.(string)

			if !ok {
				return baseMessage{},
					fmt.Errorf("%s: message headers have unexpected value type: %T",
						errPref, iVal)
			}

			headers := make(Headers)
			err := json.Unmarshal([]byte(headersStr), &headers)

			if err != nil {
				return baseMessage{}, err
			}

			msg.Headers = headers
		case "correlation_id":
			corrID, ok := iVal.(string)

			if !ok {
				return baseMessage{},
					fmt.Errorf("%s: correlation ID has unexpected value type: %T",
						errPref, iVal)
			}

			msg.CorrelationID = corrID
		case "app_id":
			appID, ok := iVal.(string)

			if !ok {
				return baseMessage{},
					fmt.Errorf("%s: application ID has unexpected value type: %T",
						errPref, iVal)
			}

			msg.AppID = appID
		case "body":
			body, ok := iVal.(string)

			if !ok {
				return baseMessage{},
					fmt.Errorf("%s: message body has unexpected value type: %T",
						errPref, iVal)
			}

			msg.Body = []byte(body)
		case "send_time":
			sendTime, err := time.Parse(time.RFC3339, iVal.(string))

			if err != nil {
				return baseMessage{}, err
			}

			msg.SendTime = sendTime
		}
	}

	if strings.HasPrefix(msgRaw.ID, "d.") {
		msg.ID = msgRaw.ID
	} else {
		msg.ID = fmt.Sprintf("%d.%s", msg.Priority, msgRaw.ID)
	}

	return msg, nil
}

// Set sets the header entries associated with key to the single element value.
func (h Headers) Set(key, value string) {
	h[key] = []string{value}
}

// Add adds the key, value pair to the header.
func (h Headers) Add(key, value string) {
	h[key] = append(h[key], value)
}

// Get gets the first value associated with the given key.
func (h Headers) Get(key string) string {
	if vals, ok := h[key]; ok {
		if len(vals) > 0 {
			return vals[0]
		}
	}

	return ""
}

// Values returns all values associated with the given key.
func (h Headers) Values(key string) []string {
	return h[key]
}

// Clone returns a copy of h or nil if h is nil.
func (h Headers) Clone() Headers {
	if h == nil {
		return nil
	}

	valsNum := 0

	for _, vals := range h {
		valsNum += len(vals)
	}

	headersClone := make(Headers, len(h))
	sharedVals := make([]string, valsNum) // shared backing array for headers' values

	for key, vals := range h {
		n := copy(sharedVals, vals)
		headersClone[key] = sharedVals[:n:n]
		sharedVals = sharedVals[n:]
	}

	return headersClone
}

// Del deletes the values associated with key.
func (h Headers) Del(key string) {
	delete(h, key)
}

// Error method returns error string.
func (e *ValidationErrors) Error() string {
	errs := make([]string, len(e.FieldErrs))

	for i, err := range e.FieldErrs {
		errs[i] = err.Message
	}

	return strings.Join(errs, "; ")
}

// Error method returns error string.
func (e *ArgumentError) Error() string {
	return e.Message
}

func getStreamPref(group, queue string) string {
	var streamPref string

	if hashTagRe.MatchString(queue) {
		streamPref = fmt.Sprintf("%s.%s", group, queue)
	} else {
		streamPref = fmt.Sprintf("{%s.%s}", group, queue)
	}

	return fmt.Sprintf("%s.%s", RedisNS, streamPref)
}
