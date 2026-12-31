package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	presenceHeartbeat = 2 * time.Second
	presenceLease     = 12 * time.Second
	maxPresenceUsers  = 4096 // bound one atomic renewal, not a capacity claim
	presenceBatch     = 256
)

// A gateway incarnation owns a snapshot and one member in each tracked
// user's sorted set. The score is a Redis-clock millisecond deadline.
// Dynamic user keys derive from the previous server-side snapshot; this
// script intentionally targets standalone Redis, not Redis Cluster shards.
// All IDs are decimal strings, avoiding Lua double precision loss for int64.
var renewPresence = redis.NewScript(`
local owner = ARGV[1]
local prefix = ARGV[2]
local ttl = tonumber(ARGV[3])
local current = cjson.decode(ARGV[4])
local old = redis.call('GET', KEYS[1])
local previous = old and cjson.decode(old) or {}
local function valid(ids)
  if type(ids) ~= 'table' or #ids > 4096 then return false end
  for _, id in ipairs(ids) do
    if type(id) ~= 'string' or #id > 19 or not string.match(id, '^[1-9][0-9]*$') then return false end
  end
  return true
end
if not valid(current) or not valid(previous) then
  return redis.error_reply('invalid presence snapshot')
end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local deadline = now + ttl
local active = {}
for _, id in ipairs(current) do active[id] = true end
for _, id in ipairs(previous) do
  if not active[id] then redis.call('ZREM', prefix .. id, owner) end
end
for _, id in ipairs(current) do
  local key = prefix .. id
  redis.call('ZREMRANGEBYSCORE', key, '-inf', string.format('%.0f', now))
  redis.call('ZADD', key, string.format('%.0f', deadline), owner)
  -- Do not shorten a key that another live gateway has already renewed.
  if redis.call('PTTL', key) < ttl * 2 then redis.call('PEXPIRE', key, ttl * 2) end
end
if ARGV[5] == 'release' then
  redis.call('DEL', KEYS[1])
else
  redis.call('SET', KEYS[1], ARGV[4], 'PX', ttl)
end
return #current
`)

// Read with a single server-clock sample for each bounded batch. Expired
// members never count even if the key persists due to another gateway.
var countPresence = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local counts = {}
for _, key in ipairs(KEYS) do
  counts[#counts + 1] = redis.call('ZCOUNT', key, '(' .. string.format('%.0f', now), '+inf')
end
return counts
`)

type PresenceStats struct {
	LeaseHealthy  bool   `json:"lease_healthy"`
	LeaseMS       int64  `json:"lease_ms"`
	LocalUsers    int64  `json:"local_users"`
	Renewals      uint64 `json:"renewals"`
	RenewalErrors uint64 `json:"renewal_errors"`
	LookupErrors  uint64 `json:"lookup_errors"`
	ReleaseErrors uint64 `json:"release_errors"`
}

// Presence uses Bus's bounded command client, but has its own lifecycle.
// One instance per process, with a fresh random incarnation on restart.
type Presence struct {
	client      *redis.Client
	prefix      string
	owner       string
	heartbeat   time.Duration
	lease       time.Duration
	healthy     atomic.Bool
	local       atomic.Int64
	renewals    atomic.Uint64
	renewErrors atomic.Uint64
	lookupErrs  atomic.Uint64
	releaseErrs atomic.Uint64
}

func (b *Bus) NewPresence() (*Presence, error) {
	return b.presenceFor(b.owner, presenceHeartbeat, presenceLease)
}

func (b *Bus) newPresence(heartbeat, lease time.Duration) (*Presence, error) {
	id, err := incarnationID()
	if err != nil {
		return nil, err
	}
	return b.presenceFor(id, heartbeat, lease)
}

func (b *Bus) presenceFor(owner string, heartbeat, lease time.Duration) (*Presence, error) {
	if heartbeat <= 0 || lease < 3*heartbeat || lease < time.Millisecond {
		return nil, errors.New("invalid presence lease")
	}
	return &Presence{
		client: b.client, prefix: "pulseim:" + b.namespace + ":presence:v1:",
		owner: owner, heartbeat: heartbeat, lease: lease,
	}, nil
}

func (p *Presence) snapshotKey() string { return p.prefix + "node:" + p.owner }
func (p *Presence) userKey(id int64) string {
	return p.prefix + "user:" + strconv.FormatInt(id, 10)
}

func encodePresence(local map[int64]bool) ([]byte, int, error) {
	ids := make([]int64, 0, min(len(local), maxPresenceUsers))
	for id, active := range local {
		if !active {
			continue
		}
		if id <= 0 || len(ids) >= maxPresenceUsers {
			return nil, 0, errors.New("invalid or oversized gateway presence")
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	strings := make([]string, len(ids))
	for i, id := range ids {
		strings[i] = strconv.FormatInt(id, 10)
	}
	data, err := json.Marshal(strings)
	return data, len(ids), err
}

func (p *Presence) refresh(ctx context.Context, local map[int64]bool) error {
	data, count, err := encodePresence(local)
	p.local.Store(int64(count))
	if err == nil {
		work, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		var got int64
		got, err = renewPresence.Run(work, p.client, []string{p.snapshotKey()}, p.owner, p.prefix+"user:", p.lease.Milliseconds(), data, "renew").Int64()
		if err == nil && got != int64(count) {
			err = errors.New("unexpected Redis lease renewal count")
		}
	}
	if err != nil {
		p.healthy.Store(false)
		p.renewErrors.Add(1)
		return err
	}
	p.renewals.Add(1)
	p.healthy.Store(true)
	return nil
}

func (p *Presence) release(ctx context.Context) error {
	p.healthy.Store(false)
	_, err := renewPresence.Run(ctx, p.client, []string{p.snapshotKey()}, p.owner, p.prefix+"user:", p.lease.Milliseconds(), "[]", "release").Int64()
	if err != nil {
		p.releaseErrs.Add(1)
	}
	return err
}

// Run is the sole writer for this incarnation. No Hub lock spans Redis IO.
// On abrupt process death the deferred release does not run; scores expire.
func (p *Presence) Run(ctx context.Context, snapshot func() map[int64]bool) {
	ticker := time.NewTicker(p.heartbeat)
	defer ticker.Stop()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := p.release(cleanup); err != nil {
			slog.Warn("presence release failed; lease will expire")
		}
	}()
	failed := false
	for ctx.Err() == nil {
		err := p.refresh(ctx, snapshot())
		if err != nil && !failed && ctx.Err() == nil {
			slog.Warn("presence renewal unavailable")
		}
		failed = err != nil
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Presence) Snapshot() PresenceStats {
	return PresenceStats{
		LeaseHealthy: p.healthy.Load(), LeaseMS: p.lease.Milliseconds(),
		LocalUsers: p.local.Load(), Renewals: p.renewals.Load(),
		RenewalErrors: p.renewErrors.Load(), LookupErrors: p.lookupErrs.Load(),
		ReleaseErrors: p.releaseErrs.Load(),
	}
}

func (p *Presence) counts(ctx context.Context, ids []int64) ([]int64, error) {
	if !p.healthy.Load() {
		return nil, errors.New("local presence lease not ready")
	}
	if len(ids) > presenceBatch {
		return nil, errors.New("oversized presence lookup batch")
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		if id <= 0 {
			return nil, errors.New("invalid presence user ID")
		}
		keys[i] = p.userKey(id)
	}
	counts, err := countPresence.Run(ctx, p.client, keys).Int64Slice()
	if err != nil {
		return nil, err
	}
	if len(counts) != len(ids) {
		return nil, errors.New("unexpected presence lookup count")
	}
	return counts, nil
}

// Lookup returns a complete view of the requested users or an error, never
// a partial map masquerading as offline. Batches cap script work.
func (p *Presence) Lookup(ctx context.Context, ids []int64) (map[int64]bool, error) {
	work, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	online := make(map[int64]bool, len(ids))
	for start := 0; start < len(ids); start += presenceBatch {
		batch := ids[start:min(start+presenceBatch, len(ids))]
		counts, err := p.counts(work, batch)
		if err != nil {
			p.lookupErrs.Add(1)
			return nil, err
		}
		for i, id := range batch {
			online[id] = counts[i] > 0
		}
	}
	return online, nil
}
