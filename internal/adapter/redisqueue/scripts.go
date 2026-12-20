package redisqueue

import "github.com/redis/go-redis/v9"

// Every scheduled run is one member of a single lexicographic sorted set (all scores 0),
// "<namespace>\0<due ms, zero padded>\0<run id>", so one namespace's runs sit together in
// due order and its first member is its head. Scripts touch only the keys they are given
// (redis.io/docs/latest/develop/programmability/eval-intro, "Script parameterization").
//
// KEYS: 1 runs (lex set), 2 index (hash: run id -> member), 3 heads (sorted set:
// namespace -> head due ms, present while the namespace has runs).
const headLua = `
local runs, index, heads = KEYS[1], KEYS[2], KEYS[3]

local function parse(member)
  return string.match(member, '^(.-)%z(%d+)%z(.*)$')
end

local function refreshHead(namespace)
  local first = redis.call('ZRANGEBYLEX', runs, '[' .. namespace .. '\0', '(' .. namespace .. '\1', 'LIMIT', 0, 1)[1]
  if not first then
    redis.call('ZREM', heads, namespace)
    return
  end
  local _, due = parse(first)
  redis.call('ZADD', heads, tonumber(due), namespace)
end
`

// enqueueScript keeps the earlier of two due times for one run, as ZADD LT did.
// KEYS[4] signal list; ARGV: namespace, due ms (padded), run id.
var enqueueScript = redis.NewScript(headLua + `
local namespace, due, run = ARGV[1], ARGV[2], ARGV[3]
local old = redis.call('HGET', index, run)
local oldNamespace
if old then
  local oldDue
  oldNamespace, oldDue = parse(old)
  if tonumber(oldDue) <= tonumber(due) then return 0 end
  redis.call('ZREM', runs, old)
end
local member = namespace .. '\0' .. due .. '\0' .. run
redis.call('ZADD', runs, 0, member)
redis.call('HSET', index, run, member)
refreshHead(namespace)
if oldNamespace and oldNamespace ~= namespace then refreshHead(oldNamespace) end
redis.call('LPUSH', KEYS[4], '1')
redis.call('LTRIM', KEYS[4], 0, 0)
return 1
`)

// popScript takes the head of the next namespace after the cursor, in namespace order
// and wrapping once, whose head is due, and moves the cursor to it: one rotation shared
// by every engine on the backend. KEYS[4] cursor; ARGV: now ms. Answers {namespace, run
// id}; nil when nothing is due.
var popScript = redis.NewScript(headLua + `
local now = tonumber(ARGV[1])
if not redis.call('ZRANGEBYSCORE', heads, '-inf', now, 'LIMIT', 0, 1)[1] then return false end

local function headAfter(namespace)
  local min = '-'
  if namespace then min = '(' .. namespace .. '\1' end
  return redis.call('ZRANGEBYLEX', runs, min, '+', 'LIMIT', 0, 1)[1]
end

local after = redis.call('GET', KEYS[4])
local wrapped = false
while true do
  local head = headAfter(after)
  if not head then
    if wrapped then return false end
    wrapped = true
    after = false
  else
    local namespace, due, run = parse(head)
    if tonumber(due) <= now then
      redis.call('ZREM', runs, head)
      redis.call('HDEL', index, run)
      refreshHead(namespace)
      redis.call('SET', KEYS[4], namespace)
      return {namespace, run}
    end
    after = namespace
  end
end
`)
