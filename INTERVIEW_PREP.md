# Nimbus interview preparation

1. **What problem does Nimbus solve?** It accepts computational jobs durably so API response time does not depend on the time needed to execute the job.
2. **Why use Go?** Goroutines and contexts give the worker a straightforward model for concurrent jobs and cancellation. Each service builds to a standalone binary.
3. **Why use a bounded worker pool?** A goroutine per slot limits both simultaneously running tasks and outstanding pull requests. This controls memory pressure and protects the database and registry.
4. **What does a slot represent?** One concurrent execution path in a worker process. Slot count is configurable per process.
5. **Why do workers pull messages?** A free slot requests work while a busy slot finishes its current job. Broker delivery naturally adapts to the rate each worker can handle.
6. **What is authoritative for task status?** PostgreSQL. Broker messages and WebSocket events coordinate work and inform clients.
7. **What queue semantics does Nimbus provide?** JetStream provides at-least-once delivery with a durable consumer and explicit acknowledgements.
8. **When does a worker acknowledge a job?** After durable completion, or after determining the delivery corresponds to state already recorded as processed.
9. **When does a worker NAK a job?** For transient claim or reporting failures and duplicate deliveries that arrive while the task has a live attempt.
10. **Why use an application lease in addition to broker acknowledgement?** Database state and message state can drift after a crash. The database lease fences updates independently of broker redelivery.
11. **How does the worker extend ownership?** A lease loop updates the current attempt's database lease and sends a JetStream InProgress notification.
12. **Can a job execute twice?** It can execute again after a lease expires. The original attempt cannot commit once it loses ownership.
13. **How does Nimbus prevent duplicate logical completion?** The current worker and attempt IDs, RUNNING state, and unexpired lease must all match inside a transaction before completion.
14. **How is submission idempotency implemented?** A unique per-owner key maps to a stored request hash and task ID. A matching replay returns the original task.
15. **What happens if an idempotency key is reused with different input?** The platform returns HTTP 409 while preserving the original job.
16. **Why does scheduling reserve both queued and running capacity?** A queued job needs a future slot. Counting it avoids continuously filling the broker while workers are saturated.
17. **How are multiple scheduler replicas coordinated?** An advisory transaction lock serializes dispatch capacity decisions. Row locks protect writes to individual tasks.
18. **How does aging reduce starvation?** Eligible tasks gain effective priority at a configured interval. Creation time breaks ties when work reaches the same effective priority.
19. **What is the FIFO policy?** A scheduler option orders eligible jobs by creation time and task ID.
20. **How are delayed jobs handled?** An availability timestamp gates dispatch. The scheduler excludes tasks whose availability timestamp is in the future.
21. **How are retry delays calculated?** The delay doubles with retry count and includes random jitter. Maximum retry count is persisted on the task.
22. **What happens when retries are exhausted?** The task is marked FAILED with an attempt outcome and a durable outbox record for the dead-letter stream.
23. **What does manual retry do?** It moves a failed task into RETRYING, resets the retry budget, clears stale execution fields and preserves attempt history.
24. **How is a cancellation race resolved?** Cancellation and completion lock the same task row. The transaction that commits first determines whether the task can still transition.
25. **How does cancellation reach a running executor?** Subsequent lease renewal or progress reporting detects lost ownership and stops the job context.
26. **What if a worker dies after saving its result?** Redelivery can occur. The worker handling the replay observes the committed state and acknowledges it without executing again.
27. **What problem does the transactional outbox solve?** It prevents a commit in PostgreSQL from being the only copy of intent to publish a job or event. Both writes occur in the same transaction.
28. **What if the relay dies after publish but before marking the outbox row?** It republishes. JetStream's deduplication window reduces replays, and task state fencing handles replays outside that window.
29. **Why is the registry a gRPC service?** Workers have a small typed internal protocol for registration, heartbeat, progress, status and completion. One connection can serve repeated calls.
30. **What happens after missing heartbeats?** The registry marks a worker UNHEALTHY and then OFFLINE. The scheduler independently recovers expired execution attempts.
31. **How do workers shut down?** They stop pulling new messages, request draining, wait for the current pool, and cancel remaining local execution once the deadline ends.
32. **How are CPU and memory derived?** On Linux with cgroup v2, CPU comes from changes in usage versus elapsed time and quota. Memory uses current usage divided by the limit.
33. **What drives horizontal scaling?** Ready backlog, queued work, available execution slots, worker CPU, and average task time feed the policy.
34. **How does the policy limit oscillation?** It enforces a cooldown between recorded actions and a sustained idle window before reducing by one replica.
35. **How does Docker scale securely?** A trusted host process executes fixed Compose operations against the worker service. Public services lack daemon access.
36. **What Kubernetes permissions does the autoscaler use?** Get and update on the scale subresource of one named Deployment in the Nimbus namespace.
37. **What happens when the broker goes offline?** The relay retries with backoff and the outbox retains publish intent. Workers leave uncertain deliveries retryable.
38. **What is Redis used for?** An atomic Redis script counts API requests per identity or unauthenticated source address. Redis also caches user statistics for two seconds.
39. **How does the browser recover from missed events?** It reconnects its WebSocket and periodically requests current state through REST.
40. **How are metrics labels chosen?** HTTP methods, route templates, and response statuses bound the label set. Individual task and worker IDs stay in logs or persisted events.
41. **What did the integration suite verify?** Registration and login, ownership, duplicate submits and deliveries, priority, cancellation, worker concurrency, gRPC fencing, live WebSocket completion, and database metrics.
42. **What did the process failure test verify?** A live worker can be forcibly killed, an unfinished task can complete on a replacement, and the controller can grow and drain its process target.
43. **Why separate submission latency from end-to-end latency?** Submission ends after persistence. End-to-end latency also includes waiting, dispatch, execution, retries, and durable completion.
44. **What did the biggest batch show?** On the native baseline, all 10,000 SHA-256 tasks completed at about 282 tasks/sec. The P95 end-to-end latency was about 31.3 seconds. Queue wait dominated the burst.
45. **What would you improve before offering a shared production service?** Establish HA backing services, data retention and recovery, per-service credentials, workload quotas, production networking policies, and container deployment verification.
