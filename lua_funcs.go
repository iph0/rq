package rq

import (
	"strings"

	"github.com/redis/go-redis/v9"
)

var luaSendMessage = strings.Join([]string{luaGetStreamKeyFunc,
	luaGetIdempotencyKeyFunc, luaCheckIdempotencyKey, luaGetDeferredMessagesKey,
	luaGetDeferredMessagesIndexKey, luaGenDeferredMessageIDFunc, luaSetIdempotencyKey, `

  local stream_pref = KEYS[1]
  local extra_params = cjson.decode(ARGV[1])

  local msg = {
    send_time = extra_params["now"],
  }

	for i = 2, #ARGV, 2 do
    msg[ARGV[i]] = ARGV[i+1]
  end

	redis.replicate_commands()

  local corr_id

  if extra_params["enable_idempotency"] and msg["correlation_id"] then
    corr_id = msg["correlation_id"]
    local err = check_idempotency_key(stream_pref, corr_id,
        extra_params["idempotency_ttl"])

    if err then
      return err
    end
  end

  local stream_key = get_stream_key(stream_pref)
  local id

  if extra_params["delay"] then
    local exists_cnt = redis.call("EXISTS", stream_key)

    if exists_cnt == 0 then
      return nil
    end

    id = gen_deferred_message_id(stream_pref, extra_params["now_epoch"])
    local deferred_until = extra_params["now_epoch"] + extra_params["delay"]
    msg["id"] = id
    msg["deferred_until"] = deferred_until

    local dfr_msgs_key = get_deferred_messages_key(stream_pref)
    redis.call("HSET", dfr_msgs_key, id, cjson.encode(msg))
    redis.call("EXPIRE", dfr_msgs_key, extra_params["deferred_max_ttl"])

    local dfr_idx_key = get_deferred_index_key(stream_pref)
    redis.call("ZADD", dfr_idx_key, deferred_until, id)
    redis.call("EXPIRE", dfr_idx_key, extra_params["deferred_max_ttl"])
  else
    local msg_arr = {}

    for k, v in pairs(msg) do
      table.insert(msg_arr, k)
      table.insert(msg_arr, v)
    end

    id = redis.call("XADD", stream_key, "NOMKSTREAM", "*", unpack(msg_arr))

    if not id then
      return nil
    end
  end

  if extra_params["enable_idempotency"] and corr_id then
    set_idempotency_key(stream_pref, corr_id, extra_params["idempotency_ttl"])
  end

  return id
`}, "\n")

var luaAck = strings.Join([]string{luaGetStreamKeyFunc, `
  local stream_pref = KEYS[1]
  local consumer_group = ARGV[1]

  local ids = {}

	for i = 2, #ARGV do
    ids[i-1] = ARGV[i]
  end

	redis.replicate_commands()

  local stream_key = get_stream_key(stream_pref)
  local chunk_size = 5000

  for i = 1, #ids, chunk_size do
      local last = math.min(i + chunk_size - 1, #ids)

      redis.call("XACK", stream_key, consumer_group, unpack(ids, i, last))
      redis.call("XDEL", stream_key, unpack(ids, i, last))
  end

  return redis.status_reply("OK")
`}, "\n")

var luaEnsureStream = strings.Join([]string{luaGetStreamKeyFunc, `
  local stream_pref = KEYS[1]
  local consumer_group = ARGV[1]

	redis.replicate_commands()

  local stream_key = get_stream_key(stream_pref)
  local reply = redis.pcall("XGROUP", "CREATE", stream_key, consumer_group, 0,
      "MKSTREAM")

  if reply["err"] then
    local err = reply["err"]

    if not string.find(err, "BUSYGROUP ") then
      return redis.error_reply(err)
    end
  end

  return redis.status_reply("OK")
`}, "\n")

var luaDeleteConsumers = strings.Join([]string{luaGetStreamKeyFunc, luaGetField, `
  local stream_pref = KEYS[1]
  local min_idle = tonumber(ARGV[1])

	redis.replicate_commands()

  local deleted_count = 0

  local stream_key = get_stream_key(stream_pref)
  local groups_info = redis.call("XINFO", "GROUPS", stream_key)

  for i, group_info in ipairs(groups_info) do
    local group = get_field(group_info, "name")
    local consumers_info = redis.call("XINFO", "CONSUMERS", stream_key, group)

    for i, cons_info in ipairs(consumers_info) do
      local cons = get_field(cons_info, "name")
      local idle = get_field(cons_info, "idle")

      if idle >= min_idle then
        redis.call("XGROUP", "DELCONSUMER", stream_key, group, cons)
        deleted_count = deleted_count + 1
      end
    end
  end

  return deleted_count
`}, "\n")

var luaDeleteDeferredMessages = strings.Join([]string{luaGetDeferredMessagesKey,
	luaGetDeferredMessagesIndexKey, `

  local stream_pref = KEYS[1]
  local ids = ARGV

  redis.replicate_commands()

  local dfr_idx_key = get_deferred_index_key(stream_pref)
  local delCnt = redis.call('ZREM', dfr_idx_key, unpack(ids))

  local dfr_msgs_key = get_deferred_messages_key(stream_pref)
  redis.call('HDEL', dfr_msgs_key, unpack(ids))

  return delCnt
`}, "\n")

var luaProcessDeferredMessages = strings.Join([]string{luaGetStreamKeyFunc,
	luaGetDeferredMessagesKey, luaGetDeferredMessagesIndexKey, `

  local stream_pref = KEYS[1]
  local now = tonumber(ARGV[1])
  local limit = tonumber(ARGV[2])

  redis.replicate_commands()

  local dfr_idx_key = get_deferred_index_key(stream_pref)
  local ids = redis.call("ZRANGEBYSCORE", dfr_idx_key, 0, now, "LIMIT", 0, limit)

  if #ids == 0 then
    return 0
  end

  local dfr_msgs_key = get_deferred_messages_key(stream_pref)
  local msgs = redis.call("HMGET", dfr_msgs_key, unpack(ids))

  for i, msg_str in ipairs(msgs) do
    local msg = cjson.decode(msg_str)
    msg['id'] = nil
    msg['deferred_until'] = nil

    local msg_arr = {}

    for k, v in pairs(msg) do
      table.insert(msg_arr, k)
      table.insert(msg_arr, v)
    end

    local stream_key = get_stream_key(stream_pref)
    local id = redis.call("XADD", stream_key, "*", unpack(msg_arr))
  end

  redis.call('ZREM', dfr_idx_key, unpack(ids))
  redis.call('HDEL', dfr_msgs_key, unpack(ids))

  return #ids
`}, "\n")

var luaListDeferredMessages = strings.Join([]string{luaGetStreamKeyFunc,
	luaGetDeferredMessagesKey, luaGetDeferredMessagesIndexKey, `

  local stream_pref = KEYS[1]
  local min = ARGV[1]
  local max = ARGV[2]

  redis.replicate_commands()

  local dfr_idx_key = get_deferred_index_key(stream_pref)
  local ids = redis.call("ZRANGE", dfr_idx_key, min, max)

  if #ids == 0 then
    return {}
  end

  local dfr_msgs_key = get_deferred_messages_key(stream_pref)
  return redis.call("HMGET", dfr_msgs_key, unpack(ids))
`}, "\n")

var luaDeleteStream = strings.Join([]string{luaGetStreamKeyFunc, luaGetField,
	luaGetDeferredMessagesKey, luaGetDeferredMessagesIndexKey, `

  local stream_pref = KEYS[1]
  local if_empty = tonumber(ARGV[1])
  local if_unused = tonumber(ARGV[2])

  redis.replicate_commands()

  local stream_key = get_stream_key(stream_pref)
  local dfr_msgs_key = get_deferred_messages_key(stream_pref)
  local dfr_idx_key = get_deferred_index_key(stream_pref)

  if if_empty > 0 then
    local stream_len = redis.call("XLEN", stream_key)

    if stream_len > 0 then
      return 0
    end

    local dfr_count = redis.call("HLEN", dfr_msgs_key)

    if dfr_count > 0 then
      return 0
    end
  end

  if if_unused > 0 then
    local groups_info = redis.call("XINFO", "GROUPS", stream_key)

    for i, group_info in ipairs(groups_info) do
      local cons_count = get_field(group_info, "consumers")

      if cons_count > 0 then
        return 0
      end
    end
  end

  local nacks_key = string.format("%s.nacks", stream_pref)
  redis.call("DEL", stream_key, nacks_key)
	redis.call("DEL", dfr_msgs_key, dfr_idx_key)

  return 1
`}, "\n")

var luaConformConsumerGroupID = strings.Join([]string{luaGetStreamKeyFunc,
	luaGetField, `

  local stream_pref = KEYS[1]
  local consumer_group = ARGV[1]
  local max_advance = tonumber(ARGV[2])

	redis.replicate_commands()

  local conformed_cnt = 0

  local stream_key = get_stream_key(stream_pref)
  local stream_info = redis.call("XINFO", "STREAM", stream_key)
  local first_entry = get_field(stream_info, "first-entry")

  if first_entry then
    local first_entry_ts = tonumber(string.match(first_entry[1], "^(%d+)%-"))
    local groups_info = redis.call("XINFO", "GROUPS", stream_key)

    for i, group_info in ipairs(groups_info) do
      local group = get_field(group_info, "name")
      local last_delivered_id = get_field(group_info, "last-delivered-id")

      local last_delivered_ts = tonumber(string.match(last_delivered_id,
        "^(%d+)%-"))

      local pending_info = redis.call("XPENDING", stream_key, group)
      local min_pending_ts = 0

      if pending_info[2] then
        min_pending_ts = tonumber(string.match(pending_info[2], "^(%d+)%-"))
      end

      if last_delivered_ts and first_entry_ts and
          (min_pending_ts == 0 or first_entry_ts < min_pending_ts) and
          last_delivered_ts - first_entry_ts > max_advance then

        redis.call("XGROUP", "SETID", stream_key, consumer_group, 0)
        conformed_cnt = conformed_cnt + 1
      end
    end
  end

  return conformed_cnt
`}, "\n")

var luaGetIdempotencyKeyFunc = `
	local function get_idempotency_key(stream_pref, corr_id)
		return string.format("%s.idmp.%s", stream_pref, corr_id)
	end
`

var luaGetStreamKeyFunc = `
	local function get_stream_key(stream_pref)
    return string.format("%s.qu", stream_pref)
	end
`

var luaGetDeferredMessagesKey = `
  local function get_deferred_messages_key(stream_pref)
    return string.format("%s.deferred_msgs", stream_pref)
  end
`

var luaGetDeferredMessagesIndexKey = `
  local function get_deferred_index_key(stream_pref)
    return string.format("%s.deferred_idx", stream_pref)
  end
`

var luaGenDeferredMessageIDFunc = `
	local function gen_deferred_message_id(stream_pref, now)
    local seq_key = string.format("%s.deferred.%s", stream_pref, now)
    local seq_val = redis.call("INCR", seq_key)

    redis.call("EXPIRE", seq_key, 10)

    return string.format("d.%s-%s", now, seq_val - 1)
	end
`

var luaCheckIdempotencyKey = `
	local function check_idempotency_key(stream_pref, corr_id)
		local idmp_key = get_idempotency_key(stream_pref, corr_id)
		local exists = redis.call("EXISTS", idmp_key)

		if exists == 1 then
			return redis.error_reply("DUPFOUND message duplicate found")
		end

		return
	end
`

var luaSetIdempotencyKey = `
	local function set_idempotency_key(stream_pref, corr_id, idmp_ttl)
		local idmp_key = get_idempotency_key(stream_pref, corr_id)
		redis.call("SET", idmp_key, "", "EX", idmp_ttl)
	end
`

var luaGetField = `
  local function get_field(flat_map, name)
    for i = 1, #flat_map, 2 do
      if flat_map[i] == name then
        return flat_map[i + 1]
      end
    end

    return nil
  end
`

var luaScripts = map[string]*redis.Script{
	"SendMessage":             redis.NewScript(luaSendMessage),
	"Ack":                     redis.NewScript(luaAck),
	"EnsureStream":            redis.NewScript(luaEnsureStream),
	"DeleteConsumers":         redis.NewScript(luaDeleteConsumers),
	"ListDeferredMessages":    redis.NewScript(luaListDeferredMessages),
	"DeleteDeferredMessages":  redis.NewScript(luaDeleteDeferredMessages),
	"ProcessDeferredMessages": redis.NewScript(luaProcessDeferredMessages),
	"DeleteStream":            redis.NewScript(luaDeleteStream),
	"ConformConsumerGroupID":  redis.NewScript(luaConformConsumerGroupID),
}

var luaScriptSrcs = map[string]string{
	luaScripts["SendMessage"].Hash():             luaSendMessage,
	luaScripts["Ack"].Hash():                     luaAck,
	luaScripts["EnsureStream"].Hash():            luaEnsureStream,
	luaScripts["DeleteConsumers"].Hash():         luaDeleteConsumers,
	luaScripts["ListDeferredMessages"].Hash():    luaListDeferredMessages,
	luaScripts["DeleteDeferredMessages"].Hash():  luaDeleteDeferredMessages,
	luaScripts["ProcessDeferredMessages"].Hash(): luaProcessDeferredMessages,
	luaScripts["DeleteStream"].Hash():            luaDeleteStream,
	luaScripts["ConformConsumerGroupID"].Hash():  luaConformConsumerGroupID,
}
