GO ?= go
GO_PACKAGES := ./api/... ./cmd/... ./internal/... ./migrations/... ./benchmarks/... ./tests/...
SERVICES := gateway scheduler registry worker autoscaler notification

.PHONY: fmt test race vet proto up down integration images frontend
fmt:
	$(GO) fmt $(GO_PACKAGES)
test:
	$(GO) test $(GO_PACKAGES)
race:
	$(GO) test -race $(GO_PACKAGES)
vet:
	$(GO) vet $(GO_PACKAGES)
proto:
	protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative api/proto/registry.proto
up:
	docker compose up --build -d
down:
	docker compose down
images:
	@for service in $(SERVICES); do docker build -f deployments/docker/backend.Dockerfile --build-arg SERVICE=$$service -t nimbus/$$service:local . || exit; done
	docker build -t nimbus/frontend:local frontend
frontend:
	cd frontend && npm ci && npm run lint && npm run build
integration:
	docker compose -f deployments/docker/test.yml up -d --wait
	NIMBUS_TEST_DATABASE_URL='postgres://nimbus:test-only@127.0.0.1:55433/postgres?sslmode=disable' NIMBUS_TEST_NATS_URL='nats://127.0.0.1:54222' NIMBUS_TEST_REDIS_URL='redis://127.0.0.1:56379/1' $(GO) test -count=1 -race ./tests
