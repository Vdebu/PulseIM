package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/redis/go-redis/v9"
)

// A bounded direct-message hint optimisation. Both members must have a
// nonempty lease set. A missing, malformed, oversized or unlistened route
// falls back to the common channel; a partial publish may be repeated.
// This is NOT a delivery guarantee: a new device may not yet be indexed.
// HTTP history reconciliation remains mandatory even for connected clients.
const maxRouteGateways = 64

var routeDirect = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local after = '(' .. string.format('%.0f', now)
local limit = tonumber(ARGV[4])
local seen = {}
local targets = {}
local sent = 0
local function fallback(reason)
  return {reason, sent, redis.call('PUBLISH', ARGV[2], ARGV[3])}
end
for _, key in ipairs(KEYS) do
  local members = redis.call('ZRANGEBYSCORE', key, after, '+inf', 'LIMIT', 0, limit + 1)
  if #members == 0 then return fallback(1) end
  if #members > limit then return fallback(2) end
  for _, owner in ipairs(members) do
    if #owner ~= 32 or not string.match(owner, '^[0-9a-f]+$') then return fallback(4) end
    if not seen[owner] then
      seen[owner] = true
      targets[#targets + 1] = owner
      if #targets > limit then return fallback(2) end
    end
  end
end
-- Resolve all targets before publishing, dedup shared gateways. Redis
-- serialises these commands; neither Lua nor PUBLISH proves browser receipt.
for _, owner in ipairs(targets) do
  local listeners = redis.call('PUBLISH', ARGV[1] .. owner, ARGV[3])
  sent = sent + listeners
  if listeners ~= 1 then return fallback(3) end
end
return {0, sent, 0}
`)

// PublishDirect accepts only the two authorised members of a direct room
// resolved from PostgreSQL. No IDs from an external request determine routing.
// All gateways subscribe to the common channel, even in targeted mode.
func (b *Bus) PublishDirect(ctx context.Context, n chat.ClusterNotice, members []int64) error {
	if n.Kind != "message" {
		return errors.New("only message notices may use direct routing")
	}
	if err := n.Validate(); err != nil {
		return err
	}
	if !b.targeted {
		return b.Publish(ctx, n)
	}
	data, err := json.Marshal(n)
	if err != nil {
		return err
	}
	work, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if len(members) != 2 || members[0] <= 0 || members[1] <= 0 || members[0] == members[1] {
		b.fallbackError.Add(1)
		return b.broadcast(work, data)
	}
	keys := make([]string, len(members))
	for i, id := range members {
		keys[i] = "pulseim:" + b.namespace + ":presence:v1:user:" + strconv.FormatInt(id, 10)
	}
	// Reserve time for a normal common-channel publish if the script fails.
	// A timed-out script may already have emitted a hint; repeat is safe.
	lookup, stop := context.WithTimeout(work, time.Second)
	result, err := routeDirect.Run(lookup, b.client, keys, b.privatePrefix, b.channel, data, maxRouteGateways).Int64Slice()
	stop()
	if err != nil || len(result) != 3 || result[0] < 0 || result[0] > 4 ||
		result[1] < 0 || result[2] < 0 || (result[0] == 0 && (result[1] < 1 || result[1] > maxRouteGateways || result[2] != 0)) {
		b.fallbackError.Add(1)
		return b.broadcast(work, data)
	}
	b.targetedRecipients.Add(uint64(result[1]))
	switch result[0] {
	case 0:
		b.targetedCount.Add(1)
		b.published.Add(1)
		return nil
	case 1:
		b.fallbackMissing.Add(1)
	case 2:
		b.fallbackBound.Add(1)
	case 3:
		b.fallbackUnsubscribed.Add(1)
	case 4:
		b.fallbackError.Add(1)
	}
	if result[2] == 0 {
		b.publishErrors.Add(1)
		return ErrNoSubscribers
	}
	b.broadcastCount.Add(1)
	b.broadcastRecipients.Add(uint64(result[2]))
	b.published.Add(1)
	return nil
}
