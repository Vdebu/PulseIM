// Package observability exposes process-local metrics with bounded labels.
package observability

import (
	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/cluster"
	"github.com/Vdebu/PulseIM/internal/rpcguard"
	"github.com/prometheus/client_golang/prometheus"
)

// Read each component once per collection. A scrape never calls a dependency
// or mutates operational state. Values simply mirror existing counters.
type field[T any] struct {
	desc *prometheus.Desc
	kind prometheus.ValueType
	read func(T) float64
}

func gauge[T any](name, help string, read func(T) float64) field[T] {
	return metric(name, help, prometheus.GaugeValue, nil, read)
}

func counter[T any](name, help string, read func(T) float64) field[T] {
	return metric(name, help, prometheus.CounterValue, nil, read)
}

func metric[T any](name, help string, kind prometheus.ValueType, labels prometheus.Labels, read func(T) float64) field[T] {
	return field[T]{prometheus.NewDesc("pulseim_"+name, help, nil, labels), kind, read}
}

type snapshotCollector[T any] struct {
	read   func() T
	fields []field[T]
}

func (c snapshotCollector[T]) Describe(ch chan<- *prometheus.Desc) {
	for _, f := range c.fields {
		ch <- f.desc
	}
}

func (c snapshotCollector[T]) Collect(ch chan<- prometheus.Metric) {
	s := c.read()
	for _, f := range c.fields {
		ch <- prometheus.MustNewConstMetric(f.desc, f.kind, f.read(s))
	}
}

func registerSnapshot[T any](reg *prometheus.Registry, read func() T, fields ...field[T]) {
	reg.MustRegister(snapshotCollector[T]{read: read, fields: fields})
}

func registerConnections(reg *prometheus.Registry, read func() chat.ConnectionStats) {
	registerSnapshot(reg, read,
		gauge("ws_connections", "Activated WebSocket connections on this gateway.", func(s chat.ConnectionStats) float64 { return float64(s.Active) }),
		gauge("ws_pending_connections", "WebSocket subscriptions not yet activated.", func(s chat.ConnectionStats) float64 { return float64(s.Pending) }),
		gauge("ws_online_users", "Distinct active users on this gateway, not globally unique.", func(s chat.ConnectionStats) float64 { return float64(s.OnlineUsers) }),
		counter("ws_evictions_total", "Slow WebSocket connections evicted by this gateway.", func(s chat.ConnectionStats) float64 { return float64(s.Evictions) }),
	)
}

func registerDB(reg *prometheus.Registry, read func() chat.BenchmarkDBStats) {
	registerSnapshot(reg, read,
		gauge("db_connections_open", "Open SQL pool connections in this process.", func(s chat.BenchmarkDBStats) float64 { return float64(s.Open) }),
		gauge("db_connections_in_use", "SQL pool connections in use in this process.", func(s chat.BenchmarkDBStats) float64 { return float64(s.InUse) }),
		gauge("db_connections_idle", "Idle SQL pool connections in this process.", func(s chat.BenchmarkDBStats) float64 { return float64(s.Idle) }),
		gauge("db_connections_max", "Configured maximum open SQL connections in this process.", func(s chat.BenchmarkDBStats) float64 { return float64(s.MaxOpen) }),
		counter("db_wait_total", "Cumulative waits for an available SQL pool connection.", func(s chat.BenchmarkDBStats) float64 { return float64(s.WaitCount) }),
		counter("db_wait_seconds_total", "Cumulative SQL pool connection wait time in seconds.", func(s chat.BenchmarkDBStats) float64 { return seconds(s.WaitNanos) }),
		counter("db_room_lock_queries_total", "Room lock acquisition queries, including unsuccessful queries.", func(s chat.BenchmarkDBStats) float64 { return float64(s.RoomLockQueries) }),
		counter("db_room_lock_query_seconds_total", "Elapsed room lock acquisition query time, not pure lock wait.", func(s chat.BenchmarkDBStats) float64 { return seconds(s.RoomLockNanos) }),
	)
}

func seconds[N ~int64 | ~uint64](n N) float64 { return float64(n) / 1e9 }
func flag(v bool) float64 {
	if v {
		return 1
	}
	return 0
}

func registerRPC(reg *prometheus.Registry, read func() rpcguard.Snapshot) {
	fields := []field[rpcguard.Snapshot]{
		gauge("rpc_client_in_flight", "Admitted RPC client calls currently in flight.", func(s rpcguard.Snapshot) float64 { return float64(s.InFlight) }),
		gauge("rpc_client_max_in_flight", "Configured local RPC client concurrency limit.", func(s rpcguard.Snapshot) float64 { return float64(s.MaxInFlight) }),
		counter("rpc_client_admitted_total", "RPC client calls admitted by the local guard.", func(s rpcguard.Snapshot) float64 { return float64(s.Admitted) }),
		counter("rpc_client_completed_total", "RPC client calls completed.", func(s rpcguard.Snapshot) float64 { return float64(s.Completed) }),
		counter("rpc_client_succeeded_total", "Successful RPC client calls.", func(s rpcguard.Snapshot) float64 { return float64(s.Succeeded) }),
		counter("rpc_client_dependency_failures_total", "Dependency failures including dependency timeouts.", func(s rpcguard.Snapshot) float64 { return float64(s.DependencyFailures) }),
		counter("rpc_client_dependency_timeouts_total", "Dependency timeouts, a subset of dependency failures.", func(s rpcguard.Snapshot) float64 { return float64(s.DependencyTimeouts) }),
		counter("rpc_client_remote_overloads_total", "RPC calls rejected by the remote service capacity limit.", func(s rpcguard.Snapshot) float64 { return float64(s.RemoteOverloads) }),
		counter("rpc_client_circuit_rejections_total", "RPC client calls rejected locally by the circuit breaker.", func(s rpcguard.Snapshot) float64 { return float64(s.RejectedCircuit) }),
		counter("rpc_client_capacity_rejections_total", "RPC client calls rejected locally by concurrency limit.", func(s rpcguard.Snapshot) float64 { return float64(s.RejectedCapacity) }),
		counter("rpc_client_business_rejections_total", "RPC business rejections, not dependency failures.", func(s rpcguard.Snapshot) float64 { return float64(s.BusinessRejections) }),
		counter("rpc_client_caller_abandoned_total", "Admitted RPC calls with abandoned caller context.", func(s rpcguard.Snapshot) float64 { return float64(s.CallerAbandoned) }),
		counter("rpc_client_elapsed_seconds_total", "Elapsed time of completed admitted RPC client calls.", func(s rpcguard.Snapshot) float64 { return seconds(s.ElapsedNS) }),
		counter("rpc_circuit_opened_total", "RPC circuit transitions to open.", func(s rpcguard.Snapshot) float64 { return float64(s.Opened) }),
		counter("rpc_circuit_half_opened_total", "RPC circuit transitions to half-open.", func(s rpcguard.Snapshot) float64 { return float64(s.HalfOpened) }),
		counter("rpc_circuit_recovered_total", "RPC circuit recoveries to closed.", func(s rpcguard.Snapshot) float64 { return float64(s.Recovered) }),
	}
	for _, state := range []rpcguard.State{rpcguard.Closed, rpcguard.Open, rpcguard.HalfOpen} {
		fields = append(fields, metric("rpc_circuit_state", "One-hot current circuit state.", prometheus.GaugeValue, prometheus.Labels{"state": string(state)}, func(s rpcguard.Snapshot) float64 { return flag(s.State == state) }))
	}
	registerSnapshot(reg, read, fields...)
}

func registerDelivery(reg *prometheus.Registry, read func() chat.DeliveryCounters) {
	registerSnapshot(reg, read,
		gauge("mq_relay_workers", "Configured outbox relay workers.", func(s chat.DeliveryCounters) float64 { return float64(s.RelayWorkers) }),
		gauge("mq_consumer_workers", "Configured RabbitMQ consumer workers.", func(s chat.DeliveryCounters) float64 { return float64(s.ConsumerWorkers) }),
		gauge("mq_active_consumers", "Active RabbitMQ consumer sessions in this process.", func(s chat.DeliveryCounters) float64 { return float64(s.ActiveConsumers) }),
		counter("mq_claim_calls_total", "Outbox claim calls, including empty results.", func(s chat.DeliveryCounters) float64 { return float64(s.ClaimCalls) }),
		counter("mq_claim_errors_total", "Failed outbox claim calls.", func(s chat.DeliveryCounters) float64 { return float64(s.ClaimErrors) }),
		counter("mq_publish_attempts_total", "RabbitMQ publish attempts.", func(s chat.DeliveryCounters) float64 { return float64(s.PublishAttempts) }),
		counter("mq_publish_confirmed_total", "RabbitMQ publish confirmations observed by this process.", func(s chat.DeliveryCounters) float64 { return float64(s.PublishConfirmed) }),
		counter("mq_publish_failures_total", "Failed or uncertain RabbitMQ publish attempts.", func(s chat.DeliveryCounters) float64 { return float64(s.PublishFailures) }),
		counter("mq_publish_seconds_total", "Elapsed time of publish attempts in seconds.", func(s chat.DeliveryCounters) float64 { return seconds(s.PublishElapsedNS) }),
		counter("mq_marked_published_total", "Outbox rows marked published after confirmation.", func(s chat.DeliveryCounters) float64 { return float64(s.MarkedPublished) }),
		counter("mq_settlement_errors_total", "Failed outbox settlement attempts.", func(s chat.DeliveryCounters) float64 { return float64(s.SettlementErrors) }),
		counter("mq_received_total", "RabbitMQ delivery frames received by this process.", func(s chat.DeliveryCounters) float64 { return float64(s.Received) }),
		counter("mq_redelivered_total", "RabbitMQ delivery frames marked redelivered.", func(s chat.DeliveryCounters) float64 { return float64(s.Redelivered) }),
		counter("mq_deduplicated_total", "Duplicate events suppressed by the local cache.", func(s chat.DeliveryCounters) float64 { return float64(s.Deduplicated) }),
		counter("mq_handler_success_total", "Successful delivery handler calls.", func(s chat.DeliveryCounters) float64 { return float64(s.HandlerSuccess) }),
		counter("mq_handler_failure_total", "Failed delivery handler calls.", func(s chat.DeliveryCounters) float64 { return float64(s.HandlerFailure) }),
		counter("mq_ack_sent_total", "Successful local ACK command writes, not browser delivery receipts.", func(s chat.DeliveryCounters) float64 { return float64(s.AckSent) }),
		counter("mq_requeue_sent_total", "Successful local requeue command writes.", func(s chat.DeliveryCounters) float64 { return float64(s.RequeueSent) }),
		counter("mq_dead_letter_requested_total", "Successful local dead-letter request command writes.", func(s chat.DeliveryCounters) float64 { return float64(s.DeadLetterRequested) }),
		counter("mq_ack_errors_total", "Failed local AMQP settlement command writes.", func(s chat.DeliveryCounters) float64 { return float64(s.AckErrors) }),
	)
}

func registerCluster(reg *prometheus.Registry, read func() cluster.Stats) {
	registerSnapshot(reg, read,
		gauge("redis_subscribed", "Whether this gateway has established its Redis subscription.", func(s cluster.Stats) float64 { return flag(s.Subscribed) }),
		counter("redis_published_total", "Redis notification publishes observed by this gateway.", func(s cluster.Stats) float64 { return float64(s.Published) }),
		counter("redis_publish_errors_total", "Redis notification publish failures.", func(s cluster.Stats) float64 { return float64(s.PublishErrors) }),
		counter("redis_received_total", "Redis notification frames received by this gateway.", func(s cluster.Stats) float64 { return float64(s.Received) }),
		counter("redis_handler_errors_total", "Redis notification handler failures.", func(s cluster.Stats) float64 { return float64(s.HandlerErrors) }),
		counter("redis_targeted_total", "Targeted notification routing operations.", func(s cluster.Stats) float64 { return float64(s.Targeted) }),
		counter("redis_broadcast_total", "Broadcast notification routing operations.", func(s cluster.Stats) float64 { return float64(s.Broadcast) }),
	)
}
