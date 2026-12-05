# Threat model

## Trust boundaries

The gateway is the public interface. Registered users may submit bounded computational workloads and read their own tasks. User JWTs carry the identity and expiry. The gateway loads the current role from the database. The admin role can read aggregate task statistics, and neither role can read another user's task details through normal task endpoints.

Workers, registry, scheduler and notification service form the internal trust domain. Workers use a shared registry bearer credential, with optional gRPC TLS using certificate and CA paths. The registry trusts any authenticated service in that domain to call registry methods. PostgreSQL and NATS credentials permit privileged control-plane operations. Run trusted images and services in the backing network.

## Controls

| Threat | Control |
| --- | --- |
| Password compromise from data leaks | bcrypt, minimum length, and no plaintext persistence |
| JWT forgery | HS256 allowlist, issuer and audience validation, one-hour expiry, strong independent secret |
| Cross-user task access | Owner predicate on reads and mutations, and owner filtering of live events |
| Browser cross-origin requests | Exact Origin allowlist, HTTP-only strict cookie, and authenticated WebSocket upgrades |
| Request flooding and expensive jobs | Redis rate limits, request size cap, executor input caps, per-task timeouts and worker resource limits |
| SQL injection | Parameterized SQL and server-selected fixed query fragments |
| Duplicate and stale execution reports | Attempt IDs, row locks, expiring leases and fenced persistence |
| Arbitrary code or file access | Predefined Go executors, no shell task type, capped base64 PNG/JPEG payload |
| Autoscaler permission abuse | Host-only Docker CLI access, Kubernetes Role limited to a named scale subresource |
| Public EC2 administration surface | Session Manager, IMDSv2 and no public inbound rules in the default Terraform layout |

## Deployment limits

Local Compose and the Kubernetes secret template are demonstration configurations. Use independent generated credentials, TLS ingress, `SECURE_COOKIES=true` with the HTTPS origin, authenticated TLS for internal backing services, Kubernetes secret encryption and workload NetworkPolicies for shared environments. Keep Prometheus and Grafana on an administrative network.

Registration is open. The demo IP rate limit uses the direct peer, so visitors behind a reverse proxy can share the unauthenticated bucket. JWTs already issued remain valid until expiry if a user clears their cookie. The local shared registry token does not provide per-worker principals. Granting an untrusted workload database or broker access bypasses gateway authorization. Container resource telemetry is derived from Linux cgroup v2 files and reports zero when those measurements are unavailable.

Inspect release scans and update pinned runtime images before exposing an installation. The repository tests authorization and durability behavior. Penetration testing, high-availability backing service configuration and production incident runbooks remain outside the demo verification.
