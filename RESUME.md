# Nimbus résumé material

**Nimbus | Distributed Cloud Task Orchestration Platform**

Built a Go task orchestrator with a Gin REST API, gRPC worker coordination, PostgreSQL execution state, JetStream delivery, Redis rate limiting, and a Next.js operations dashboard.

- Implemented a priority scheduler, bounded concurrent workers, and transactional outbox processing. Used idempotency keys and fenced execution leases to protect durable task results from duplicate delivery and stale workers.
- Verified task ownership, automatic retry and crash recovery against PostgreSQL, Redis and JetStream. Forcibly killed a live Go worker and observed its interrupted task complete on a replacement.
- Built a workload-based replica controller with cooldowns and graceful draining. Verified scale-up and scale-down against live worker processes through an integration adapter.
- Benchmarked 10,000 SHA-256 tasks across four local worker processes and four concurrent user accounts. Recorded 282 completed tasks/sec and zero failures on the native test host.
