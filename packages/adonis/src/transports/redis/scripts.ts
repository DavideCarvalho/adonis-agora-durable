/**
 * The Lua scripts of the native Redis broker (see `broker.ts` for the key layout). Every script works
 * on ONE queue, whose keys share a hash tag, and is atomic: a message is never in two places, or in
 * none, whatever dies half way.
 *
 * Entry fields: `n` name, `d` data (JSON), `j` job id, `m` failed attempts so far, `s` times its
 * consumer went silent, `o` options (JSON: attempts, backoff, dedupe TTL, priority). A prioritized message lives in the priority set; the
 * stream holds a ticket for it (`p` = 1), exchanged for the most urgent message when it is read.
 */

/** Shared: put one message on the stream (or, prioritized, in the set with a ticket on the stream). */
const PUT = `
local function put(stream, prio, seq, f, p)
  if p > 0 then
    local n = redis.call('INCR', seq) % 4294967296
    redis.call('ZADD', prio, string.format('%.0f', p * 4294967296 + n), string.format('%.0f', n) .. '|' .. cjson.encode(f))
    redis.call('XADD', stream, '*', 'p', '1')
  else
    redis.call('XADD', stream, '*', unpack(f))
  end
end
`;

/** Shared: whether `me` still holds the message `id`. */
const OWNS = `
local function owns(stream, group, me, id)
  local p = redis.call('XPENDING', stream, group, id, id, 1)
  return p[1] ~= nil and p[1][2] == me
end
`;

/** Shared: take a message off the queue. */
const DROP = `
local function drop(stream, group, bound, id)
  redis.call('XDEL', stream, id)
  redis.call('XACK', stream, group, id)
  redis.call('HDEL', bound, id)
end
`;

/**
 * KEYS: stream, prio, seq. ARGV: jobKeyPrefix, then per message: jobId ('' = none), priority (0 =
 * none), name, data, options ('' = none). A job id already on the queue (or finished within its dedupe TTL)
 * adds nothing. Returns how many were added.
 */
export const ADD = `${PUT}
local added = 0
for i = 2, #ARGV, 5 do
  local fresh = true
  if ARGV[i] ~= '' then fresh = redis.call('SET', ARGV[1] .. ARGV[i], 'q', 'NX') end
  if fresh then
    local f = { 'n', ARGV[i + 2], 'd', ARGV[i + 3] }
    if ARGV[i] ~= '' then f[5] = 'j'; f[6] = ARGV[i] end
    if ARGV[i + 4] ~= '' then f[#f + 1] = 'o'; f[#f + 1] = ARGV[i + 4] end
    put(KEYS[1], KEYS[2], KEYS[3], f, tonumber(ARGV[i + 1]))
    added = added + 1
  end
end
return added`;

/**
 * KEYS: stream, bound. ARGV: group, jobKeyPrefix, then per message: id, jobId, dedupeTtl, held
 * ('1' = it came through a priority ticket). The job id stays taken until `dedupeTtl` ms after the
 * message was added.
 */
export const ACK = `
local ids = {}
local now
for i = 3, #ARGV, 4 do
  ids[#ids + 1] = ARGV[i]
  if ARGV[i + 1] ~= '' then
    local ttl = tonumber(ARGV[i + 2])
    if ttl > 0 then
      if not now then
        local t = redis.call('TIME')
        now = t[1] * 1000 + math.floor(t[2] / 1000)
      end
      ttl = tonumber(string.match(ARGV[i], '^(%d+)')) + ttl - now
    end
    if ttl > 0 then
      redis.call('SET', ARGV[2] .. ARGV[i + 1], 'd', 'PX', string.format('%.0f', ttl))
    else
      redis.call('DEL', ARGV[2] .. ARGV[i + 1])
    end
  end
  if ARGV[i + 3] == '1' then redis.call('HDEL', KEYS[2], ARGV[i]) end
end
redis.call('XDEL', KEYS[1], unpack(ids))
return redis.call('XACK', KEYS[1], ARGV[1], unpack(ids))`;

/**
 * KEYS: prio, bound. ARGV: ticket ids. Each ticket's message as a JSON array of fields: the one it was
 * already exchanged for (a redelivery), else the most urgent one waiting. `false` for a ticket left
 * without one.
 */
export const BIND = `
local out = {}
for i = 1, #ARGV do
  local blob = redis.call('HGET', KEYS[2], ARGV[i])
  if not blob then
    local top = redis.call('ZPOPMIN', KEYS[1])
    if top[1] then
      blob = string.sub(top[1], string.find(top[1], '|', 1, true) + 1)
      redis.call('HSET', KEYS[2], ARGV[i], blob)
    end
  end
  out[i] = blob or false
end
return out`;

/**
 * Put a message this consumer holds back on the queue. KEYS: stream, prio, seq, bound, delayed. ARGV:
 * group, consumer, id, dueAt (0 = now), priority, fields as a JSON array, nonce. Returns 0 (and does
 * nothing) when another consumer took the message over.
 */
export const REQUEUE = `${PUT}${OWNS}${DROP}
if not owns(KEYS[1], ARGV[1], ARGV[2], ARGV[3]) then return 0 end
if ARGV[4] == '0' then
  put(KEYS[1], KEYS[2], KEYS[3], cjson.decode(ARGV[6]), tonumber(ARGV[5]))
else
  redis.call('ZADD', KEYS[5], ARGV[4], ARGV[7] .. '|' .. ARGV[5] .. '|' .. ARGV[6])
end
drop(KEYS[1], ARGV[1], KEYS[4], ARGV[3])
return 1`;

/**
 * Give up on a message this consumer holds. KEYS: stream, bound, dead. ARGV: group, consumer, id,
 * jobKey ('' = none), reason, oldest dead id kept, fields as a JSON array. Returns 0 when another
 * consumer took the message over.
 */
export const BURY = `${OWNS}${DROP}
if not owns(KEYS[1], ARGV[1], ARGV[2], ARGV[3]) then return 0 end
local f = cjson.decode(ARGV[7])
f[#f + 1] = 'reason'
f[#f + 1] = ARGV[5]
redis.call('XADD', KEYS[3], 'MAXLEN', '~', 1000, '*', unpack(f))
redis.call('XTRIM', KEYS[3], 'MINID', '~', ARGV[6])
if ARGV[4] ~= '' then redis.call('DEL', ARGV[4]) end
drop(KEYS[1], ARGV[1], KEYS[2], ARGV[3])
return 1`;

/** Move the delayed messages that are due onto the stream. KEYS: stream, prio, seq, delayed. ARGV:
 *  now. Returns the next due time, or ''. */
export const PROMOTE = `${PUT}
local due = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', ARGV[1], 'LIMIT', 0, 1000)
for i = 1, #due do
  local a = string.find(due[i], '|', 1, true)
  local b = string.find(due[i], '|', a + 1, true)
  put(KEYS[1], KEYS[2], KEYS[3], cjson.decode(string.sub(due[i], b + 1)), tonumber(string.sub(due[i], a + 1, b - 1)))
  redis.call('ZREM', KEYS[4], due[i])
end
local nxt = redis.call('ZRANGE', KEYS[4], 0, 0, 'WITHSCORES')
return nxt[2] or ''`;

/** Keep the lease on the messages this consumer still runs. KEYS: stream. ARGV: group, consumer, ids.
 *  A message another consumer took over is left alone. Returns how many are still held. */
export const RENEW = `${OWNS}
local held = {}
for i = 3, #ARGV do
  if owns(KEYS[1], ARGV[1], ARGV[2], ARGV[i]) then held[#held + 1] = ARGV[i] end
end
if #held > 0 then
  redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, unpack(held), 'JUSTID')
end
return #held`;

/**
 * Put the messages of consumers silent for a lease back on the queue, counting the stall (`s`): they
 * are then read like any other, so nobody runs more than its concurrency. KEYS: stream, prio, seq,
 * bound. ARGV: group, consumer, leaseMs, limit. Returns how many.
 */
export const RECLAIM = `${PUT}${DROP}
local cursor = '0-0'
local left = tonumber(ARGV[4])
local moved = 0
repeat
  local r = redis.call('XAUTOCLAIM', KEYS[1], ARGV[1], ARGV[2], ARGV[3], cursor, 'COUNT', left)
  cursor = r[1]
  for _, e in ipairs(r[2]) do
    if e and e[2] then
      local f = e[2]
      if f[1] == 'p' then
        local blob = redis.call('HGET', KEYS[4], e[1])
        f = blob and cjson.decode(blob)
      end
      if f then
        local at, p = nil, 0
        for i = 1, #f, 2 do
          if f[i] == 's' then at = i + 1 end
          if f[i] == 'o' then p = cjson.decode(f[i + 1]).p or 0 end
        end
        if at then f[at] = tostring(tonumber(f[at]) + 1) else f[#f + 1] = 's'; f[#f + 1] = '1' end
        put(KEYS[1], KEYS[2], KEYS[3], f, p)
      else
        -- A ticket not exchanged yet: another one for the message still waiting.
        redis.call('XADD', KEYS[1], '*', 'p', '1')
      end
      drop(KEYS[1], ARGV[1], KEYS[4], e[1])
      moved = moved + 1
      left = left - 1
    end
  end
until cursor == '0-0' or left <= 0
return moved`;

/** Forget this consumer (ARGV[2]) if it holds nothing, and any other idle for ARGV[3] ms that holds
 *  nothing: a consumer that crashed leaves its name behind. KEYS: stream. ARGV[1]: group. */
export const FORGET = `
local ok, all = pcall(redis.call, 'XINFO', 'CONSUMERS', KEYS[1], ARGV[1])
if not ok or all.err then return 0 end
local gone = 0
for _, c in ipairs(all) do
  local v = {}
  for i = 1, #c, 2 do v[c[i]] = c[i + 1] end
  if v.pending == 0 and (v.name == ARGV[2] or v.idle > tonumber(ARGV[3])) then
    redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], v.name)
    gone = gone + 1
  end
end
return gone`;
