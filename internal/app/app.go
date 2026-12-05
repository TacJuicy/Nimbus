package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	pb "nimbus/api/proto"
	"nimbus/internal/autoscaler"
	"nimbus/internal/database"
	"nimbus/internal/gateway"
	"nimbus/internal/messaging"
	"nimbus/internal/registry"
	"nimbus/internal/worker"
	"nimbus/migrations"
)

func Main(service string) {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", service))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, service); err != nil && ctx.Err() == nil {
		slog.Error("service failed", "error", err)
		os.Exit(1)
	}
}
func run(ctx context.Context, service string) error {
	if service == "autoscaler" && env("SCALING_MODE", "off") == "off" {
		<-ctx.Done()
		return nil
	}
	init, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var store database.Store
	if service != "notification" {
		url := os.Getenv("DATABASE_URL")
		if url == "" {
			return errors.New("DATABASE_URL is required")
		}
		cfg, err := pgxpool.ParseConfig(url)
		if err != nil {
			return err
		}
		cfg.ConnConfig.RuntimeParams["timezone"] = "UTC"
		cfg.MaxConns = 12
		db, err := pgxpool.NewWithConfig(init, cfg)
		if err != nil {
			return err
		}
		defer db.Close()
		if err = migrations.Apply(init, db); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		store = database.Store{DB: db}
	}
	token := os.Getenv("REGISTRY_TOKEN")
	if (service == "worker" || service == "registry") && len(token) < 32 {
		return errors.New("REGISTRY_TOKEN must be at least 32 characters")
	}
	ttl := seconds("WORKER_TTL_SECONDS", 15, 5)
	switch service {
	case "registry":
		return serveRegistry(ctx, store, token, ttl)
	case "autoscaler":
		return scaleWorkers(ctx, store)
	}
	nc, err := nats.Connect(env("NATS_URL", "nats://localhost:4222"), nats.Name("nimbus-"+service), nats.MaxReconnects(-1), nats.ReconnectJitter(250*time.Millisecond, 2*time.Second))
	if err != nil {
		return err
	}
	defer nc.Close()
	if service == "gateway" {
		secret := os.Getenv("JWT_SECRET")
		if len(secret) < 32 {
			return errors.New("JWT_SECRET must be at least 32 characters")
		}
		opts, err := redis.ParseURL(env("REDIS_URL", "redis://localhost:6379"))
		if err != nil {
			return err
		}
		cache := redis.NewClient(opts)
		defer cache.Close()
		server := gateway.Server{Store: store, Redis: cache, NATS: nc, Secret: secret, Origin: env("WEB_ORIGIN", "http://localhost:3000"), SecureCookies: os.Getenv("SECURE_COOKIES") == "true", RatePerMinute: int64(integer("API_RATE_PER_MINUTE", 600, 1, 100000)), ScalingPolicy: scalingPolicy(), Shutdown: ctx}
		return gateway.Serve(ctx, env("HTTP_ADDR", ":8080"), server.Router())
	}
	ack := seconds("ACK_WAIT_SECONDS", 30, 4)
	broker, err := messaging.Setup(init, nc, ack)
	if err != nil {
		return err
	}
	switch service {
	case "scheduler":
		policy := env("SCHEDULING_POLICY", "priority")
		if policy != "priority" && policy != "fifo" {
			return errors.New("invalid SCHEDULING_POLICY")
		}
		runParallel(ctx,
			func(ctx context.Context) {
				loop(ctx, "dispatch", 100*time.Millisecond, 4*time.Second, func(c context.Context) error {
					return store.Dispatch(c, seconds("PRIORITY_AGING_SECONDS", 30, 1), ttl, policy)
				})
			},
			func(ctx context.Context) { loop(ctx, "lease recovery", time.Second, 4*time.Second, store.Recover) },
			func(ctx context.Context) { relay(ctx, store, broker) },
		)
	case "notification":
		loop(ctx, "notification forwarding", time.Second, 0, func(c context.Context) error { return messaging.Notify(c, nc, broker.Events) })
	case "worker":
		transport, err := clientTransport()
		if err != nil {
			return err
		}
		conn, err := grpc.NewClient(env("REGISTRY_ADDR", "localhost:9090"), grpc.WithTransportCredentials(transport), grpc.WithPerRPCCredentials(serviceKey{token, transport.Info().SecurityProtocol != "insecure"}))
		if err != nil {
			return err
		}
		defer conn.Close()
		return worker.Run(ctx, worker.Config{ID: uuid.New(), Slots: integer("WORKER_SLOTS", 4, 1, 128), Heartbeat: seconds("HEARTBEAT_SECONDS", 3, 1), Lease: min(seconds("LEASE_SECONDS", 12, 4), ack), Store: store, Jobs: broker.Jobs, Registry: pb.NewRegistryClient(conn)})
	default:
		return errors.New("unknown service")
	}
	return nil
}
func runParallel(ctx context.Context, loops ...func(context.Context)) {
	done := make(chan struct{}, len(loops))
	for _, run := range loops {
		go func() { run(ctx); done <- struct{}{} }()
	}
	for range loops {
		<-done
	}
}
func loop(ctx context.Context, name string, period, deadline time.Duration, action func(context.Context) error) {
	for ctx.Err() == nil {
		scoped := ctx
		cancel := func() {}
		if deadline > 0 {
			scoped, cancel = context.WithTimeout(ctx, deadline)
		}
		err := action(scoped)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn(name, "error", err)
		}
		if !sleep(ctx, period) {
			return
		}
	}
}
func relay(ctx context.Context, store database.Store, broker messaging.Broker) {
	delay := 100 * time.Millisecond
	for ctx.Err() == nil {
		scoped, cancel := context.WithTimeout(ctx, 4*time.Second)
		found, err := messaging.RelayOne(scoped, store, broker.JS)
		cancel()
		if err == nil {
			delay = 100 * time.Millisecond
			if found {
				continue
			}
		} else {
			slog.Warn("outbox relay", "error", err)
			delay = min(5*time.Second, delay*2)
		}
		if !sleep(ctx, delay+time.Duration(time.Now().UnixNano()%int64(delay/4))) {
			return
		}
	}
}
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
func serveRegistry(ctx context.Context, store database.Store, token string, ttl time.Duration) error {
	listener, err := net.Listen("tcp", env("GRPC_ADDR", ":9090"))
	if err != nil {
		return err
	}
	defer listener.Close()
	options := []grpc.ServerOption{grpc.UnaryInterceptor(registry.Auth(token)), grpc.MaxRecvMsgSize(3 << 20)}
	if cert := os.Getenv("GRPC_TLS_CERT"); cert != "" {
		transport, err := credentials.NewServerTLSFromFile(cert, os.Getenv("GRPC_TLS_KEY"))
		if err != nil {
			return err
		}
		options = append(options, grpc.Creds(transport))
	}
	srv := grpc.NewServer(options...)
	service := registry.Service{Store: store}
	pb.RegisterRegistryServer(srv, service)
	sweep, cancel := context.WithCancel(ctx)
	defer cancel()
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		loop(sweep, "worker health scan", time.Second, 4*time.Second, func(c context.Context) error { return service.Sweep(c, ttl) })
	}()
	defer func() { cancel(); <-sweepDone }()
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err = <-done:
		return err
	case <-ctx.Done():
		timer := time.AfterFunc(6*time.Second, srv.Stop)
		defer timer.Stop()
		srv.GracefulStop()
		return <-done
	}
}

type serviceKey struct {
	token string
	tls   bool
}

func (s serviceKey) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + s.token}, nil
}
func (s serviceKey) RequireTransportSecurity() bool { return s.tls }
func clientTransport() (credentials.TransportCredentials, error) {
	ca := os.Getenv("GRPC_TLS_CA")
	if ca == "" {
		return insecure.NewCredentials(), nil
	}
	data, err := os.ReadFile(ca)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(data) {
		return nil, errors.New("invalid gRPC CA")
	}
	return credentials.NewTLS(&tls.Config{RootCAs: roots, ServerName: os.Getenv("GRPC_TLS_SERVER_NAME"), MinVersion: tls.VersionTLS12}), nil
}
func scalingPolicy() map[string]int {
	minimum := integer("MIN_WORKERS", 1, 0, 128)
	return map[string]int{"min_workers": minimum, "max_workers": integer("MAX_WORKERS", 6, max(1, minimum), 128), "target_backlog": integer("TARGET_BACKLOG", 8, 1, 10000), "high_cpu_percent": integer("HIGH_CPU_PERCENT", 80, 1, 100), "cooldown_seconds": integer("SCALING_COOLDOWN_SECONDS", 30, 1, 3600)}
}
func scaleWorkers(ctx context.Context, store database.Store) error {
	var target autoscaler.Target
	switch os.Getenv("SCALING_MODE") {
	case "docker":
		target = autoscaler.Docker{Directory: env("COMPOSE_DIR", ".")}
	case "kubernetes":
		var err error
		target, err = autoscaler.Kubernetes(env("K8S_NAMESPACE", "nimbus"), env("K8S_WORKER_DEPLOYMENT", "worker"))
		if err != nil {
			return err
		}
	default:
		return errors.New("unsupported scaling mode")
	}
	policy := scalingPolicy()
	controller := autoscaler.Controller{Store: store, Target: target, Policy: autoscaler.Policy{
		Min: policy["min_workers"], Max: policy["max_workers"], Slots: integer("WORKER_SLOTS", 4, 1, 128),
		TargetBacklog: policy["target_backlog"], HighCPU: float64(policy["high_cpu_percent"]),
		Cooldown: time.Duration(policy["cooldown_seconds"]) * time.Second,
	}}
	loop(ctx, "autoscaler reconciliation", 5*time.Second, 45*time.Second, controller.Tick)
	return nil
}
func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func integer(key string, fallback, low, high int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return max(low, min(high, fallback))
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < low || n > high {
		slog.Warn("invalid configuration value; using default", "key", key)
		return max(low, min(high, fallback))
	}
	return n
}
func seconds(key string, fallback, low int) time.Duration {
	return time.Duration(integer(key, fallback, low, 3600)) * time.Second
}
