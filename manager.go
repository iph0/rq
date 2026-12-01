package rq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	sort_pkg "sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bsm/redislock"
	"github.com/redis/go-redis/v9"
)

const (
	defaultMsgsCount    = 10
	defaultScanCount    = 10000
	lockTTL             = time.Minute
	lockObtainTimeout   = 10 * time.Second
	lockBackoffInterval = 100 * time.Microsecond
)

var (
	// ErrQueueNotFound queue is not found.
	ErrQueueNotFound = fmt.Errorf("%s: queue is not found", errPref)

	// ErrGroupNotFound group is not found.
	ErrGroupNotFound = fmt.Errorf("%s: group is not found", errPref)
)

var groupNameRe = regexp.MustCompile(fmt.Sprintf(`^%s\.(.+)\.queues$`, RedisNS))
var queueNameRe = regexp.MustCompile(fmt.Sprintf(`^%s\.(?:(?:\{([^{}]+)\})|(.+))\.\d$`,
	RedisNS))
var idmpKeyRe = regexp.MustCompile(`idmp\.(?:.+)$`)

var msgIDRe = regexp.MustCompile(`^(\d)\.(\d+(?:-\d+)?)$`)
var deferredMsgIDRe = regexp.MustCompile(`^d\.\d+-\d+$`)

// Manager type represents manager instance.
type Manager struct {
	config  *ManagerConfig
	rdb     redis.UniversalClient
	rlocker *redislock.Client
}

// ManagerConfig type represents manager config.
type ManagerConfig struct {
	RedisClient redis.UniversalClient
}

// GroupInfo type represents full information about group.
type GroupInfo struct {
	Name   string            `json:"name"`
	Queues []*QueueInfoShort `json:"queues,omitempty"`
}

// GroupInfoShort type represents short information about group.
type GroupInfoShort struct {
	Name           string `json:"name"`
	QueuesCount    int64  `json:"queues_count"`
	TotalCount     int64  `json:"total_count"`
	ReadyCount     int64  `json:"ready_count"`
	UnackedCount   int64  `json:"unacked_count"`
	DeferredCount  int64  `json:"deferred_count"`
	ConsumersCount int64  `json:"consumers_count"`
}

// QueueInfo type represents full information about queue.
type QueueInfo struct {
	Name          string        `json:"name"`
	Group         string        `json:"group"`
	TotalCount    int64         `json:"total_count"`
	ReadyCount    int64         `json:"ready_count"`
	UnackedCount  int64         `json:"unacked_count"`
	DeferredCount int64         `json:"deferred_count"`
	Streams       []*StreamInfo `json:"streams,omitempty"`
}

// QueueInfoShort type represents short information about queue.
type QueueInfoShort struct {
	Name           string `json:"name"`
	Group          string `json:"group"`
	TotalCount     int64  `json:"total_count"`
	ReadyCount     int64  `json:"ready_count"`
	UnackedCount   int64  `json:"unacked_count"`
	DeferredCount  int64  `json:"deferred_count"`
	ConsumersCount int64  `json:"consumers_count"`
}

// QueueInfoMinimal type represents minimal information about queue.
type QueueInfoMinimal struct {
	Name       string `json:"name"`
	Group      string `json:"group"`
	TotalCount int64  `json:"total_count"`
}

// Message type represents message instance.
type Message struct {
	baseMessage
	DeferredUntil *time.Time `json:"deferred_until,omitempty"`
}

// StreamInfo type represents information about stream.
type StreamInfo struct {
	Name            string               `json:"name"`
	Length          int64                `json:"length"`
	RadixTreeKeys   int64                `json:"radix_tree_keys"`
	RadixTreeNodes  int64                `json:"radix_tree_nodes"`
	LastGeneratedID string               `json:"last_generated_id,omitempty"`
	ConsumerGroups  []*ConsumerGroupInfo `json:"consumer_groups,omitempty"`
}

// ConsumerGroupInfo type represents information about consumer group.
type ConsumerGroupInfo struct {
	Name            string                `json:"name,omitempty"`
	LastDeliveredID string                `json:"last_delivered_id,omitempty"`
	PELCount        int64                 `json:"pel_count"`
	Consumers       []*StreamConsumerInfo `json:"consumers,omitempty"`
}

// StreamConsumerInfo type represents information about consumer.
type StreamConsumerInfo struct {
	Name     string    `json:"name,omitempty"`
	SeenTime time.Time `json:"seen_time,omitempty"`
	PELCount int64     `json:"pel_count"`
}

type SortFunc[T any] func([]T) func(int, int) bool

// NewManager method creates new manager instance.
func NewManager(config ManagerConfig) (*Manager, error) {
	if config.RedisClient == nil {
		panic(fmt.Sprintf("%s: redis client is not specified", errPref))
	}

	m := &Manager{
		config:  &config,
		rdb:     config.RedisClient,
		rlocker: redislock.New(config.RedisClient),
	}

	return m, nil
}

// ListGroups method returns list of groups with extended information and
// total number of groups.
func (m *Manager) ListGroups(ctx context.Context, sort SortFunc[*GroupInfo],
	skip, limit int) ([]*GroupInfo, int, error) {

	groupsKey := getGroupsKey()
	groups, err := m.rdb.SMembers(ctx, groupsKey).Result()

	if err != nil {
		return nil, 0, err
	}

	groupsInfo := make([]*GroupInfo, len(groups))

	for i, grp := range groups {
		queues, err := m.listQueues(ctx, grp)

		if err != nil {
			return nil, 0, err
		}

		groupsInfo[i] = &GroupInfo{
			Name:   grp,
			Queues: queues,
		}
	}

	if sort != nil {
		sort_pkg.Slice(groupsInfo, sort(groupsInfo))
	}

	total := len(groupsInfo)
	groupsInfo = applySkipLimit(groupsInfo, skip, limit)

	return groupsInfo, total, nil
}

// ListGroupsShort method returns list of groups and total number of groups.
func (m *Manager) ListGroupsShort(ctx context.Context,
	sort SortFunc[*GroupInfoShort], skip, limit int) ([]*GroupInfoShort, int, error) {

	groupsKey := getGroupsKey()
	groups, err := m.rdb.SMembers(ctx, groupsKey).Result()

	if err != nil {
		return nil, 0, err
	}

	groupsInfo := make([]*GroupInfoShort, len(groups))

	for i, grp := range groups {
		queues, err := m.listQueues(ctx, grp)

		if err != nil {
			return nil, 0, err
		}

		groupInfo := &GroupInfoShort{
			Name:        grp,
			QueuesCount: int64(len(queues)),
		}

		for _, qu := range queues {
			groupInfo.TotalCount += qu.TotalCount
			groupInfo.ReadyCount += qu.ReadyCount
			groupInfo.UnackedCount += qu.UnackedCount
			groupInfo.DeferredCount += qu.DeferredCount
			groupInfo.ConsumersCount += qu.ConsumersCount
		}

		groupsInfo[i] = groupInfo
	}

	if sort != nil {
		sort_pkg.Slice(groupsInfo, sort(groupsInfo))
	}

	total := len(groupsInfo)
	groupsInfo = applySkipLimit(groupsInfo, skip, limit)

	return groupsInfo, total, nil
}

// ListQueues method returns list of queues in specified group and
// total number of queues in this group.
func (m *Manager) ListQueues(ctx context.Context, group string,
	sort SortFunc[*QueueInfoShort], skip, limit int) ([]*QueueInfoShort, int, error) {

	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return nil, 0, err
	} else if !grpExists {
		return nil, 0, ErrGroupNotFound
	}

	queuesInfo, err := m.listQueues(ctx, group)

	if err != nil {
		return nil, 0, err
	}

	if sort != nil {
		sort_pkg.Slice(queuesInfo, sort(queuesInfo))
	}

	total := len(queuesInfo)
	queuesInfo = applySkipLimit(queuesInfo, skip, limit)

	return queuesInfo, total, nil
}

// ListQueuesAll method returns list of queues and total number of queues.
func (m *Manager) ListQueuesAll(ctx context.Context,
	sort SortFunc[*QueueInfoShort], skip, limit int) ([]*QueueInfoShort, int, error) {

	groupsKey := getGroupsKey()
	groups, err := m.rdb.SMembers(ctx, groupsKey).Result()

	if err != nil {
		return nil, 0, err
	}

	var queuesInfo []*QueueInfoShort

	for _, grp := range groups {
		queueInfoBatch, err := m.listQueues(ctx, grp)

		if err != nil {
			return nil, 0, err
		}

		queuesInfo = append(queuesInfo, queueInfoBatch...)
	}

	if sort != nil {
		sort_pkg.Slice(queuesInfo, sort(queuesInfo))
	}

	total := len(queuesInfo)
	queuesInfo = applySkipLimit(queuesInfo, skip, limit)

	return queuesInfo, total, nil
}

// ListQueuesMinimal method returns list of queues in specified group in minimal
// format and total number of queues in this group.
func (m *Manager) ListQueuesMinimal(ctx context.Context, group string,
	sort SortFunc[*QueueInfoMinimal], skip, limit int) ([]*QueueInfoMinimal, int, error) {

	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return nil, 0, err
	} else if !grpExists {
		return nil, 0, ErrGroupNotFound
	}

	queuesInfo, err := m.listQueuesMinimal(ctx, group)

	if err != nil {
		return nil, 0, err
	}

	if sort != nil {
		sort_pkg.Slice(queuesInfo, sort(queuesInfo))
	}

	total := len(queuesInfo)
	queuesInfo = applySkipLimit(queuesInfo, skip, limit)

	return queuesInfo, total, nil
}

// GetQueueInfo method returns extended information about queue.
func (m *Manager) GetQueueInfo(ctx context.Context, group, queue string) (*QueueInfo, error) {
	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return nil, err
	} else if !grpExists {
		return nil, ErrGroupNotFound
	}

	quExists, err := m.QueueExists(ctx, group, queue)

	if err != nil {
		return nil, err
	} else if !quExists {
		return nil, ErrQueueNotFound
	}

	streamPref := getStreamPref(group, queue)

	pipe := m.rdb.Pipeline().(*redis.Pipeline)
	xLenCmds := make([]*redis.IntCmd, priorityCount)
	xInfoCmds := make([]*redis.XInfoStreamFullCmd, priorityCount)

	for pr := 0; pr < priorityCount; pr++ {
		stream := fmt.Sprintf("%s.%d", streamPref, pr)
		xLenCmds[pr] = pipe.XLen(ctx, stream)
		xInfoCmds[pr] = pipe.XInfoStreamFull(ctx, stream, 1)
	}

	dfdMsgsHashKey := fmt.Sprintf("%s.deferred_msgs", streamPref)
	hlenCmd := pipe.HLen(ctx, dfdMsgsHashKey)

	pipe.Exec(ctx)

	var unackedCount int64 = 0
	var totalCount int64 = 0
	streamsInfo := make([]*StreamInfo, priorityCount)

	for pr := 0; pr < priorityCount; pr++ {
		err := xLenCmds[pr].Err()

		if err != nil {
			return nil, err
		}

		totalCount += xLenCmds[pr].Val()

		err = xInfoCmds[pr].Err()

		if err != nil {
			if strings.HasPrefix(err.Error(), "ERR no such key") {
				continue
			}

			return nil, err
		}

		xStreamInfo := xInfoCmds[pr].Val()

		streamInfo := &StreamInfo{
			Name:            fmt.Sprintf("%s.%d", streamPref, pr),
			Length:          xStreamInfo.Length,
			RadixTreeKeys:   xStreamInfo.RadixTreeKeys,
			RadixTreeNodes:  xStreamInfo.RadixTreeNodes,
			LastGeneratedID: xStreamInfo.LastGeneratedID,
			ConsumerGroups:  make([]*ConsumerGroupInfo, len(xStreamInfo.Groups)),
		}

		for i, xGroupInfo := range xStreamInfo.Groups {
			unackedCount += xGroupInfo.PelCount

			groupInfo := &ConsumerGroupInfo{
				Name:            xGroupInfo.Name,
				LastDeliveredID: xGroupInfo.LastDeliveredID,
				PELCount:        xGroupInfo.PelCount,
				Consumers:       make([]*StreamConsumerInfo, len(xGroupInfo.Consumers)),
			}

			for j, xConsInfo := range xGroupInfo.Consumers {
				groupInfo.Consumers[j] = &StreamConsumerInfo{
					Name:     xConsInfo.Name,
					SeenTime: xConsInfo.SeenTime,
					PELCount: xConsInfo.PelCount,
				}
			}

			streamInfo.ConsumerGroups[i] = groupInfo
		}

		streamsInfo[pr] = streamInfo
	}

	return &QueueInfo{
		Name:          queue,
		Group:         group,
		TotalCount:    totalCount,
		ReadyCount:    totalCount - unackedCount,
		UnackedCount:  unackedCount,
		DeferredCount: hlenCmd.Val(),
		Streams:       streamsInfo,
	}, nil
}

// ListMessages method returns list of messages without deleting them from queue.
func (m *Manager) ListMessages(ctx context.Context, group, queue, start,
	stop string, count uint32) ([]Message, error) {

	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	if start == "" {
		start = "-"
	}

	if stop == "" {
		stop = "+"
	}

	if count == 0 {
		count = defaultMsgsCount
	}

	startPr, startID, err := parseRangeBoundaryID(start)

	if err != nil {
		return nil, &ArgumentError{
			ArgName: "start",
			Message: fmt.Sprintf("%s: invalid start boundary specified: %s; %s",
				errPref, start, err),
		}
	}

	stopPr, stopID, err := parseRangeBoundaryID(stop)

	if err != nil {
		return nil, &ArgumentError{
			ArgName: "stop",
			Message: fmt.Sprintf("%s: invalid stop boundary specified: %s; %s",
				errPref, stop, err),
		}
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return nil, err
	} else if !grpExists {
		return nil, ErrGroupNotFound
	}

	quExists, err := m.QueueExists(ctx, group, queue)

	if err != nil {
		return nil, err
	} else if !quExists {
		return nil, ErrQueueNotFound
	}

	streamPref := getStreamPref(group, queue)
	var msgs []Message

	if startPr > stopPr {
		return nil, nil
	} else if startPr == stopPr {
		stream := fmt.Sprintf("%s.%d", streamPref, startPr)
		msgsRaw, err := m.rdb.XRangeN(ctx, stream, startID, stopID,
			int64(count)).Result()

		if err != nil {
			return nil, err
		}

		for _, msgRaw := range msgsRaw {
			msg, err := newMessage(msgRaw)

			if err != nil {
				return nil, err
			}

			msgs = append(msgs, msg)
		}
	} else {
		msgsCount := int64(count)

		for pr := startPr; pr <= stopPr; pr++ {
			stream := fmt.Sprintf("%s.%d", streamPref, pr)
			var locStartID string
			var locStopID string

			if pr == startPr {
				locStartID = startID
				locStopID = "+"
			} else if pr == stopPr {
				locStartID = "-"
				locStopID = stopID
			} else {
				locStartID = "-"
				locStopID = "+"
			}

			msgsRaw, err := m.rdb.XRangeN(ctx, stream, locStartID, locStopID,
				msgsCount).Result()

			if err != nil {
				return nil, err
			}

			for _, msgRaw := range msgsRaw {
				msg, err := newMessage(msgRaw)

				if err != nil {
					return nil, err
				}

				msgs = append(msgs, msg)
			}

			msgsCount -= int64(len(msgsRaw))

			if msgsCount <= 0 {
				break
			}
		}
	}

	return msgs, nil
}

func (m *Manager) ListDeferredMessages(ctx context.Context, group, queue string,
	min, max int) ([]Message, error) {

	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return nil, err
	} else if !grpExists {
		return nil, ErrGroupNotFound
	}

	quExists, err := m.QueueExists(ctx, group, queue)

	if err != nil {
		return nil, err
	} else if !quExists {
		return nil, ErrQueueNotFound
	}

	streamPref := getStreamPref(group, queue)
	msgsRaw, err := luaScripts["ListDeferredMessages"].Run(ctx, m.rdb,
		[]string{streamPref}, min, max).Slice()

	if err != nil {
		return nil, err
	}

	var msgs []Message

	for _, iMsg := range msgsRaw {
		msgStr, ok := iMsg.(string)

		if !ok {
			return nil,
				fmt.Errorf("%s: returned message has unexpected value type: %T",
					errPref, iMsg)
		}

		var msgRaw map[string]any
		err := json.Unmarshal([]byte(msgStr), &msgRaw)

		if err != nil {
			return nil, err
		}

		id, ok := msgRaw["id"].(string)

		if !ok {
			return nil,
				fmt.Errorf("%s: \"id\" field has unexpected value type: %T", errPref,
					msgRaw["id"])
		}

		msg, err := newMessage(
			redis.XMessage{
				ID:     id,
				Values: msgRaw,
			},
		)

		if err != nil {
			return nil, err
		}

		msgs = append(msgs, msg)
	}

	return msgs, nil
}

// EnsureQueue method creates streams and metadata for queue in Redis if they are not exists.
func (m *Manager) EnsureQueue(ctx context.Context, group, queue string) error {
	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	return m.ensureQueue(ctx, group, queue)
}

// HealQueues method creates missing streams and missing metadata for all non consistent queues.
func (m *Manager) HealQueues(ctx context.Context) ([]string, int, error) {
	grpsInfo, _, err := m.ListGroups(ctx, nil, 0, 0)

	if err != nil {
		return nil, 0, err
	}

	grpMap := make(map[string]map[string]struct{})

	for _, grpInfo := range grpsInfo {
		if _, ok := grpMap[grpInfo.Name]; !ok {
			queuesInfo, err := m.listQueues(ctx, grpInfo.Name)

			if err != nil {
				return nil, 0, err
			}

			queueMap := make(map[string]struct{})

			for _, queueInfo := range queuesInfo {
				if _, ok := queueMap[queueInfo.Name]; !ok {
					queueMap[queueInfo.Name] = struct{}{}
				}
			}

			grpMap[grpInfo.Name] = queueMap

		}
	}

	keys, err := m.findAllKeys(ctx)

	if err != nil {
		return nil, 0, err
	}

	grpsToHealMap := make(map[string]map[string]struct{})

	for _, key := range keys {
		subm := groupNameRe.FindStringSubmatch(key)

		if subm == nil {
			continue
		}

		grp := subm[1]

		if _, ok := grpMap[grp]; !ok {
			grpMap[grp] = make(map[string]struct{})
			grpsToHealMap[grp] = make(map[string]struct{})
		}
	}

	for _, key := range keys {
		if idmpKeyRe.MatchString(key) {
			continue
		}

		subm := queueNameRe.FindStringSubmatch(key)

		if subm == nil {
			continue
		}

		grpAndQueue := subm[1]

		if grpAndQueue == "" {
			grpAndQueue = subm[2]
		}

		strTemp := grpAndQueue

		for {
			i := strings.LastIndex(strTemp, ".")

			if i < 0 {
				return nil, 0, fmt.Errorf("group not found: %s", grpAndQueue)
			}

			grp := strTemp[:i]

			if queueMap, ok := grpMap[grp]; ok {
				queue := grpAndQueue[i+1:]

				if queue == "" {
					return nil, 0, fmt.Errorf("unexpected group and queue name format: %s",
						grpAndQueue)
				}

				if _, ok := queueMap[queue]; !ok {
					if _, ok := grpsToHealMap[grp]; !ok {
						grpsToHealMap[grp] = make(map[string]struct{})
					}

					queuesToHealMap := grpsToHealMap[grp]

					queueMap[queue] = struct{}{}
					queuesToHealMap[queue] = struct{}{}
				}

				break
			}

			strTemp = strTemp[:i]
		}
	}

	var healedQueues []string
	healedCnt := 0

	for grp, queuesToHealMap := range grpsToHealMap {
		grpExists, err := m.GroupExists(ctx, grp)

		if err != nil {
			return nil, 0, err
		}

		for queue := range queuesToHealMap {
			quExists, err := m.QueueExists(ctx, grp, queue)

			if err != nil {
				return nil, 0, err
			}

			if grpExists && quExists {
				continue
			}

			err = m.ensureQueue(ctx, grp, queue)

			if err != nil {
				return nil, 0, err
			}

			grpAndQueue := fmt.Sprintf("%s.%s", grp, queue)
			healedQueues = append(healedQueues, grpAndQueue)
			healedCnt++
		}
	}

	return healedQueues, healedCnt, nil
}

// DeleteGroup method deletes group and all nested queues.
func (m *Manager) DeleteGroup(ctx context.Context, group string) error {
	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return err
	} else if !grpExists {
		return ErrGroupNotFound
	}

	queuesKey := getQueuesKey(group)
	queues, err := m.rdb.SMembers(ctx, queuesKey).Result()

	if err != nil {
		return err
	}

	for _, queue := range queues {
		err := m.deleteQueue(ctx, group, queue, false, false)

		if err != nil {
			return err
		}
	}

	groupsKey := fmt.Sprintf("%s.groups", RedisNS)
	_, err = m.rdb.SRem(ctx, groupsKey, group).Result()

	if err != nil {
		return err
	}

	return nil
}

// DeleteQueue method deletes queue.
func (m *Manager) DeleteQueue(ctx context.Context, group, queue string,
	ifEmpty bool, ifUnused bool) error {

	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return err
	} else if !grpExists {
		return ErrGroupNotFound
	}

	quExists, err := m.QueueExists(ctx, group, queue)

	if err != nil {
		return err
	} else if !quExists {
		return ErrQueueNotFound
	}

	return m.deleteQueue(ctx, group, queue, ifEmpty, ifUnused)
}

// DeleteConsumers method deletes idle consumers.
func (m *Manager) DeleteConsumers(ctx context.Context, group, queue string,
	minIdle time.Duration) (int64, error) {

	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return 0, err
	} else if !grpExists {
		return 0, ErrGroupNotFound
	}

	quExists, err := m.QueueExists(ctx, group, queue)

	if err != nil {
		return 0, err
	} else if !quExists {
		return 0, ErrQueueNotFound
	}

	streamPref := getStreamPref(group, queue)

	delCnt, err := luaScripts["DeleteConsumers"].Run(ctx, m.rdb,
		[]string{streamPref}, priorityCount,
		int64(minIdle/time.Millisecond)).Int64()

	if err != nil {
		if strings.Contains(err.Error(), "ERR no such key") {
			return 0, ErrQueueNotFound
		}

		return 0, err
	}

	return delCnt, nil
}

// DeleteMessages method deletes messages which are not read yet.
func (m *Manager) DeleteMessages(ctx context.Context, group, queue string,
	ids ...string) (int64, error) {

	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	if len(ids) == 0 {
		return 0, nil
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return 0, err
	} else if !grpExists {
		return 0, ErrGroupNotFound
	}

	quExists, err := m.QueueExists(ctx, group, queue)

	if err != nil {
		return 0, err
	} else if !quExists {
		return 0, ErrQueueNotFound
	}

	idsBatches := make(map[int][]string)

	for _, id := range ids {
		pr, rawID, err := parseMessageID(id)

		if err != nil {
			return 0, &ArgumentError{
				ArgName: "ids",
				Message: fmt.Sprintf("%s: invalid message ID specified: %s; %s",
					errPref, id, err),
			}
		}

		idsBatches[pr] = append(idsBatches[pr], rawID)
	}

	streamPref := getStreamPref(group, queue)
	pipe := m.rdb.Pipeline()
	cmds := make(map[int]*redis.IntCmd, len(idsBatches))

	for pr, ids := range idsBatches {
		stream := fmt.Sprintf("%s.%d", streamPref, pr)
		cmds[pr] = pipe.XDel(ctx, stream, ids...)
	}

	_, err = pipe.Exec(ctx)

	if err != nil {
		return 0, err
	}

	var delCnt int64 = 0

	for _, cmd := range cmds {
		delCnt += cmd.Val()
	}

	return delCnt, nil
}

// DeleteDeferredMessages method deletes deferred messages by its IDs.
func (m *Manager) DeleteDeferredMessages(ctx context.Context, group,
	queue string, ids ...string) (int64, error) {

	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	if len(ids) == 0 {
		return 0, nil
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return 0, err
	} else if !grpExists {
		return 0, ErrGroupNotFound
	}

	quExists, err := m.QueueExists(ctx, group, queue)

	if err != nil {
		return 0, err
	} else if !quExists {
		return 0, ErrQueueNotFound
	}

	streamPref := getStreamPref(group, queue)
	args := make([]any, len(ids))

	for i, id := range ids {
		if !deferredMsgIDRe.MatchString(id) {
			return 0, &ArgumentError{
				ArgName: "ids",
				Message: fmt.Sprintf("%s: invalid message ID specified: %s", errPref,
					id),
			}
		}

		args[i] = id
	}

	delCnt, err := luaScripts["DeleteDeferredMessages"].Run(ctx, m.rdb,
		[]string{streamPref}, args...).Int64()

	if err != nil {
		return 0, err
	}

	return delCnt, nil
}

// ConformConsumerGroupID checks and resets consumer group ID if needed.
func (m *Manager) ConformConsumerGroupID(ctx context.Context, group, queue string,
	maxAdvance time.Duration) (int, error) {

	if group == "" {
		panic(fmt.Sprintf("%s: group is not specified", errPref))
	}

	if queue == "" {
		panic(fmt.Sprintf("%s: queue is not specified", errPref))
	}

	grpExists, err := m.GroupExists(ctx, group)

	if err != nil {
		return 0, err
	} else if !grpExists {
		return 0, ErrGroupNotFound
	}

	quExists, err := m.QueueExists(ctx, group, queue)

	if err != nil {
		return 0, err
	} else if !quExists {
		return 0, ErrQueueNotFound
	}

	streamPref := getStreamPref(group, queue)
	cnfCnt, err := luaScripts["ConformConsumerGroupID"].Run(ctx, m.rdb,
		[]string{streamPref}, consumerGroup, priorityCount,
		int64(maxAdvance/time.Millisecond)).Int()

	if err != nil {
		if strings.Contains(err.Error(), "ERR no such key") {
			return 0, ErrQueueNotFound
		}

		return 0, err
	}

	return cnfCnt, nil
}

func (m *Manager) GroupExists(ctx context.Context, group string) (bool, error) {
	groupsKey := fmt.Sprintf("%s.groups", RedisNS)

	return m.rdb.SIsMember(ctx, groupsKey, group).Result()
}

func (m *Manager) QueueExists(ctx context.Context, group, queue string) (bool, error) {
	queuesKey := getQueuesKey(group)
	return m.rdb.SIsMember(ctx, queuesKey, queue).Result()
}

func (m *Manager) listQueues(ctx context.Context, group string) ([]*QueueInfoShort, error) {
	queuesKey := getQueuesKey(group)
	queues, err := m.rdb.SMembers(ctx, queuesKey).Result()

	if err != nil {
		return nil, err
	}

	pipe := m.rdb.Pipeline()
	queuesCount := len(queues)
	xLenCmds := make([][]*redis.IntCmd, queuesCount)
	xInfoCmds := make([][]*redis.XInfoGroupsCmd, queuesCount)
	hlenCmds := make([]*redis.IntCmd, queuesCount)

	for i, queue := range queues {
		streamPref := getStreamPref(group, queue)
		xLenCmds[i] = make([]*redis.IntCmd, priorityCount)
		xInfoCmds[i] = make([]*redis.XInfoGroupsCmd, priorityCount)

		for pr := 0; pr < priorityCount; pr++ {
			stream := fmt.Sprintf("%s.%d", streamPref, pr)
			xLenCmds[i][pr] = pipe.XLen(ctx, stream)
			xInfoCmds[i][pr] = pipe.XInfoGroups(ctx, stream)
		}

		dfdMsgsHashKey := fmt.Sprintf("%s.deferred_msgs", streamPref)
		hlenCmds[i] = pipe.HLen(ctx, dfdMsgsHashKey)
	}

	pipe.Exec(ctx)

	queuesInfo := make([]*QueueInfoShort, queuesCount)

	for i, qu := range queues {
		var unackedCount int64 = 0
		var totalCount int64 = 0
		var consCount int64 = 0

		for pr := 0; pr < priorityCount; pr++ {
			err := xLenCmds[i][pr].Err()

			if err != nil {
				return nil, err
			}

			totalCount += xLenCmds[i][pr].Val()

			err = xInfoCmds[i][pr].Err()

			if err != nil {
				if strings.HasPrefix(err.Error(), "ERR no such key") {
					continue
				}

				return nil, err
			}

			groupsInfo := xInfoCmds[i][pr].Val()

			for _, grpInfo := range groupsInfo {
				unackedCount += grpInfo.Pending
				consCount += grpInfo.Consumers
			}
		}

		queuesInfo[i] = &QueueInfoShort{
			Name:           qu,
			Group:          group,
			TotalCount:     totalCount,
			ReadyCount:     totalCount - unackedCount,
			UnackedCount:   unackedCount,
			DeferredCount:  hlenCmds[i].Val(),
			ConsumersCount: consCount,
		}
	}

	return queuesInfo, nil
}

func (m *Manager) listQueuesMinimal(ctx context.Context, group string) ([]*QueueInfoMinimal, error) {
	queuesKey := getQueuesKey(group)
	queues, err := m.rdb.SMembers(ctx, queuesKey).Result()

	if err != nil {
		return nil, err
	}

	pipe := m.rdb.Pipeline()
	queuesCount := len(queues)
	xLenCmds := make([][]*redis.IntCmd, queuesCount)

	for i, queue := range queues {
		streamPref := getStreamPref(group, queue)
		xLenCmds[i] = make([]*redis.IntCmd, priorityCount)

		for pr := 0; pr < priorityCount; pr++ {
			stream := fmt.Sprintf("%s.%d", streamPref, pr)
			xLenCmds[i][pr] = pipe.XLen(ctx, stream)
		}
	}

	pipe.Exec(ctx)

	queuesInfo := make([]*QueueInfoMinimal, queuesCount)

	for i, qu := range queues {
		var totalCount int64 = 0

		for pr := 0; pr < priorityCount; pr++ {
			err := xLenCmds[i][pr].Err()

			if err != nil {
				return nil, err
			}

			totalCount += xLenCmds[i][pr].Val()
		}

		queuesInfo[i] = &QueueInfoMinimal{
			Name:       qu,
			Group:      group,
			TotalCount: totalCount,
		}
	}

	return queuesInfo, nil
}

func (m *Manager) ensureQueue(ctx context.Context, group, queue string) error {
	lockKey := getRedisLockKey(group, queue)
	retrStrg := redislock.LinearBackoff(lockBackoffInterval)
	lockCtx, cancel := context.WithDeadline(ctx, time.Now().Add(lockObtainTimeout))

	defer cancel()

	rl, err := m.rlocker.Obtain(lockCtx, lockKey, lockTTL,
		&redislock.Options{
			RetryStrategy: retrStrg,
		},
	)

	if err != nil {
		return err
	}

	defer rl.Release(ctx)

	pipe := m.rdb.Pipeline()

	groupsKey := getGroupsKey()
	pipe.SAdd(ctx, groupsKey, group)

	queuesKey := getQueuesKey(group)
	pipe.SAdd(ctx, queuesKey, queue)

	_, err = pipe.Exec(ctx)

	if err != nil {
		return err
	}

	streamPref := getStreamPref(group, queue)
	_, err = luaScripts["EnsureStreams"].Run(ctx, m.rdb, []string{streamPref},
		consumerGroup, priorityCount).Result()

	if err != nil {
		return err
	}

	return nil
}

func (m *Manager) deleteQueue(ctx context.Context, group, queue string,
	ifEmpty bool, ifUnused bool) error {

	lockKey := getRedisLockKey(group, queue)
	retrStrg := redislock.LinearBackoff(lockBackoffInterval)
	lockCtx, cancel := context.WithDeadline(ctx, time.Now().Add(lockObtainTimeout))

	defer cancel()

	rl, err := m.rlocker.Obtain(lockCtx, lockKey, lockTTL,
		&redislock.Options{
			RetryStrategy: retrStrg,
		},
	)

	if err != nil {
		return err
	}

	defer rl.Release(ctx)

	streamPref := getStreamPref(group, queue)
	delCnt, err := luaScripts["DeleteStreams"].Run(ctx, m.rdb, []string{streamPref},
		priorityCount, ifEmpty, ifUnused).Int()

	if err != nil {
		return err
	}

	if delCnt > 0 {
		queuesKey := getQueuesKey(group)
		_, err = m.rdb.SRem(ctx, queuesKey, queue).Result()

		if err != nil {
			return err
		}
	}

	return nil
}

func (m *Manager) findAllKeys(ctx context.Context) ([]string, error) {
	match := fmt.Sprintf("%s.*", RedisNS)
	var keys []string
	mx := &sync.Mutex{}

	switch rdb := m.rdb.(type) {
	case *redis.ClusterClient:
		err := rdb.ForEachMaster(ctx,
			func(ctx context.Context, mrdb *redis.Client) error {
				keysBatch, err := scan(ctx, match, mrdb)

				if err != nil {
					return err
				}

				mx.Lock()
				defer mx.Unlock()

				keys = append(keys, keysBatch...)

				return nil
			},
		)

		if err != nil {
			return nil, err
		}
	case *redis.Client:
		var err error
		keys, err = scan(ctx, match, rdb)

		if err != nil {
			return nil, err
		}
	}

	return keys, nil
}

func scan(ctx context.Context, match string, rdb *redis.Client) ([]string, error) {
	var keys []string
	var cursor uint64

	for {
		var keysBatch []string
		var err error

		keysBatch, cursor, err = rdb.Scan(ctx, cursor, match, defaultScanCount).Result()

		if err != nil {
			return nil, err
		}

		keys = append(keys, keysBatch...)

		if cursor == 0 {
			break
		}
	}

	return keys, nil
}

func newMessage(msgRaw redis.XMessage) (Message, error) {
	bmsg, err := newBaseMessage(msgRaw)

	if err != nil {
		return Message{}, err
	}

	msg := Message{
		baseMessage: bmsg,
	}

	vals := msgRaw.Values

	if vals["deferred_until"] != nil {
		deferredUntilUnix, ok := vals["deferred_until"].(float64)

		if !ok {
			return Message{},
				fmt.Errorf("%s: \"deferred_until\" field has unexpected value type: %T",
					errPref, vals["deferred_until"])
		}

		deferredUntil := time.Unix(int64(deferredUntilUnix), 0)
		msg.DeferredUntil = &deferredUntil
	}

	return msg, nil
}

func parseRangeBoundaryID(id string) (int, string, error) {
	if id == "-" {
		return PriorityHighest, id, nil
	} else if id == "+" {
		return PriorityLowest, id, nil
	}

	exclusive := false

	if strings.HasPrefix(id, "(") {
		id = id[1:]
		exclusive = true
	}

	pr, rawID, err := parseMessageID(id)

	if err != nil {
		return 0, "", err
	}

	if exclusive {
		rawID = "(" + rawID
	}

	return pr, rawID, nil
}

func parseMessageID(id string) (int, string, error) {
	subm := msgIDRe.FindStringSubmatch(id)

	if subm == nil {
		return 0, "", errors.New("invalid message ID format")
	}

	pr, err := strconv.Atoi(subm[1])

	if err != nil {
		return 0, "", err
	}

	rawID := subm[2]

	if pr > PriorityLowest || pr < PriorityHighest {
		return 0, "", errors.New("invalid message ID format")
	}

	return pr, rawID, nil
}

func applySkipLimit[T any](arr []T, skip, limit int) []T {
	arrLen := len(arr)

	if skip >= arrLen {
		return nil
	}

	if skip < 0 {
		skip = 0
	}

	if limit <= 0 {
		limit = arrLen
	}

	lastIdx := skip + limit

	if lastIdx > arrLen {
		lastIdx = arrLen
	}

	return arr[skip:lastIdx]
}

func getGroupsKey() string {
	return fmt.Sprintf("%s.groups", RedisNS)
}

func getQueuesKey(group string) string {
	return fmt.Sprintf("%s.%s.queues", RedisNS, group)
}

func getRedisLockKey(group, queue string) string {
	streamPref := getStreamPref(group, queue)
	return fmt.Sprintf("%s.lock", streamPref)
}
