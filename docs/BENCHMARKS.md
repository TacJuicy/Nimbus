# Benchmark results

The following single runs used a Windows amd64 host with 20 logical processors. PostgreSQL 16.11, NATS 2.11.12 with JetStream, Redis 7.4.7, the Go services, and the load generator ran as native processes over loopback. Each worker had 16 execution slots. The load baseline used Go 1.26.4 before the dependency update. The crash and scaling run used Go 1.26.11. Tests used SHA-256 workloads for load and time-based simulation for recovery. Figures describe this setup and workload.

| Tasks | Users | Concurrent submissions | Workers | Accepted/s | Completed/s | End-to-end mean | P95 | P99 | Failure rate |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 1 | 4 | 2 | 772.6 | 136.5 | 310.9 ms | 462.5 ms | 611.3 ms | 0% |
| 1,000 | 2 | 12 | 4 | 2,018.0 | 269.3 | 1,948.4 ms | 3,109.8 ms | 3,166.9 ms | 0% |
| 10,000 | 4 | 24 | 4 | 3,573.3 | 282.2 | 19,701.1 ms | 31,256.6 ms | 32,371.4 ms | 0% |

| Tasks | HTTP submission mean | P95 | P99 | Time from first creation to last completion |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 5.12 ms | 9.79 ms | 47.15 ms | 0.73 s |
| 1,000 | 5.93 ms | 10.94 ms | 37.78 ms | 3.71 s |
| 10,000 | 6.70 ms | 8.05 ms | 14.82 ms | 35.43 s |

HTTP submission latency is measured at the load generator. End-to-end latency comes from persisted creation and completion time and includes queue wait. Completion throughput divides durable completions by elapsed database time from first creation to last completion. Failure rate includes unsuccessful submissions and terminal job failures.

## Crash recovery and scaling

| Scenario | Measured time |
| --- | ---: |
| Kill an executing worker, expire its lease, retry a four-second simulation, and persist completion on a replacement | 9.26 s |
| Submit a three-task burst and observe three registered workers, starting with one | 61.63 ms |
| Finish the backlog and return to one worker after both scale-down targets drained | 987.34 ms |

These are single-run values from `TestNativeCrashAndScaling`. It runs actual worker processes and the production controller logic with a test process adapter, four-second leases, and a 250 ms scaling cooldown. Docker/Kubernetes container startup and their default cooldown configuration have separate timing characteristics.

A separate Docker Compose run submitted 14 eight-second simulations with four slots per worker and a two-second controller cooldown. The host controller increased the running worker containers from two to four in **5.23 s** after controller startup. After the jobs completed, it returned to one running worker in **15.58 s**. This ran against the real Docker Compose adapter.

A Kubernetes run on kind submitted the same 14 simulations with a two-second controller cooldown. The Deployment reached four desired replicas in **1.25 s** from burst submission and returned to one desired replica in **12.01 s** after completion. All 14 jobs completed. The Kubernetes timestamps measure changes to the desired replica count.

## Reproduce

For a disposable Compose stack, bind PostgreSQL to loopback using the optional override. Set `API_RATE_PER_MINUTE=30000` in `.env`; keep this setting confined to the benchmark environment.

```bash
docker compose -f docker-compose.yml -f deployments/docker/scaling.yml up --build -d --scale worker=4
export BENCHMARK_DATABASE_URL='postgres://nimbus:nimbus-local-postgres@127.0.0.1:55432/nimbus?sslmode=disable'
go run ./benchmarks/load -tasks 100 -users 1 -concurrency 4
go run ./benchmarks/load -tasks 1000 -users 2 -concurrency 12
go run ./benchmarks/load -tasks 10000 -users 4 -concurrency 24
```

Run with `--scale worker=2` for the two-worker comparison. On PowerShell, use `$env:BENCHMARK_DATABASE_URL='...'` and the same Go commands. Seven account pairs fit the default 15-request address bucket. Wait for its expiry before repeating a full suite from the same address. The load generator requires an isolated test database and leaves generated accounts and jobs for inspection.

With PostgreSQL, NATS and Redis running locally, the Windows runner in `scripts/start-native-bench.ps1` builds and launches four Go services and the workers. Set `DATABASE_URL`, `NATS_URL`, `REDIS_URL`, `JWT_SECRET`, `REGISTRY_TOKEN`, and `BENCHMARK_URL` to the isolated services. Optionally set `HTTP_ADDR`, `GRPC_ADDR`, and `REGISTRY_ADDR` to matching loopback addresses. Run `./scripts/start-native-bench.ps1 -Workers 4 -Slots 16`. The runner starts at most two worker processes for the first run and adds the rest before the second.

For the crash and scaling measurement, set the integration environment from the README and run `go test -v -count=1 ./tests -run '^TestNativeCrashAndScaling$'`. The test logs the measurements and verifies the replacement attempt and worker lifecycle against PostgreSQL.
