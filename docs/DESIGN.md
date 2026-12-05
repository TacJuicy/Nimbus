# Design notes

## Dispatch and execution

Go provides inexpensive goroutines, context-driven cancellation, and a single deployable binary per service. Each worker runs one JetStream pull loop per slot. A pull loop asks for one delivery, executes it before pulling again, and leaves acknowledgment until after the durable result. A wait group joins the pool on shutdown. An atomic counter reports in-flight work to the registry. Channels signal completion, stream events, and bound work in the load generator.

The scheduler applies an advisory transaction lock to serialize capacity calculations. It subtracts both queued and running tasks from registered capacity. It locks eligible task rows with `FOR UPDATE SKIP LOCKED` and produces dispatch records in the same transaction. Priority aging promotes eligible work up to CRITICAL and breaks ties by original creation time. FIFO is available through `SCHEDULING_POLICY`. A delayed task ages from its eligibility time.

## State, retries and failure recovery

The task row is the authoritative execution state. Claiming a queued task creates a new attempt ID and a lease. Progress, renewal and completion checks require the current worker, attempt and unexpired lease. Row locking determines the winner if cancellation and completion race. The status endpoint exposes attempt history and structured execution events.

A worker extends its database lease and JetStream acknowledgement window while it owns an attempt. The scheduler closes expired attempts and moves them to RETRYING or FAILED. Exponential backoff with jitter delays retries. Exhausted tasks publish a dead-letter event. Registry heartbeat transitions are for visibility and scheduling capacity. Recovery still runs if a heartbeat disappears without a clean deregistration.

Messages are at least once. Retrying a task may redo computation, so workloads have no external side effects. A replay while a task runs is NAKed with delay. A replay against an already processed task can be acknowledged, and attempt fencing prevents a second logical completion. A manual retry starts a new retry budget while retaining previous attempts and events.

## Publishing and live updates

JetStream supports durable pull consumption with explicit acknowledgement and redelivery. The outbox stores task events and jobs in the database transaction that changes state. The relay publishes with an outbox-derived message ID and marks the row after broker confirmation. A relay crash between those steps can cause a replay. JetStream deduplication is bounded in time, so consumers still validate task state. Failed publications use capped exponential backoff and jitter.

The notification service consumes the JetStream events stream and broadcasts on Core NATS. Gateway WebSockets are authenticated, match the configured Origin, enforce token expiry, and filter task events by owner. Live notifications can be missed during a disconnect or when a client cannot keep up. The browser periodically reads current state through REST and reconnects automatically. Redis caches per-user statistics for two seconds and rate-limits API requests.

## Elasticity and partitions

The autoscaler compares desired replicas to backlog, queued jobs, free slots, worker CPU, and average completed task duration. A cooldown limits changes. Scale-down adds a sustained idle window and releases one replica at a time. The host adapter calls Docker Compose for one service. The Kubernetes adapter updates the named Deployment scale subresource. Terminating workers stop intake, drain for up to 25 seconds, and let any unfinished attempts recover by lease expiration.

An advisory transaction lock prevents two controller loops from concurrently changing replicas. Replica updates happen through an external API. A successful update followed by a failed database commit can leave the audit row missing. Reconciliation reads replica count again on the next tick. Workload pressure can outrun a configured maximum or the cluster's node capacity.

When PostgreSQL becomes unavailable, durable state changes fail and the worker leaves the delivery retryable. When NATS is unavailable, records accumulate in the outbox. If a worker loses registry connectivity, its execution may time out, its result retries are bounded, and a stale result is fenced. During a Redis outage the API rate limiter fails closed.
