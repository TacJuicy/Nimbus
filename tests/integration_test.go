package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	pb "nimbus/api/proto"
	"nimbus/internal/database"
	"nimbus/internal/gateway"
	"nimbus/internal/messaging"
	"nimbus/internal/registry"
	"nimbus/internal/task"
	"nimbus/internal/worker"
	"nimbus/migrations"
)

func TestDistributedLifecycle(t *testing.T) {
	url := os.Getenv("NIMBUS_TEST_DATABASE_URL")
	natsURL := os.Getenv("NIMBUS_TEST_NATS_URL")
	redisURL := os.Getenv("NIMBUS_TEST_REDIS_URL")
	if url == "" || natsURL == "" || redisURL == "" {
		t.Skip("set NIMBUS_TEST_DATABASE_URL, NIMBUS_TEST_NATS_URL and NIMBUS_TEST_REDIS_URL to isolated test services")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, url)
	must(t, err)
	defer db.Close()
	// Each run gets its own schema. JetStream must point to a dedicated test server.
	schema := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = db.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	defer db.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	config := db.Config()
	config.ConnConfig.RuntimeParams["search_path"] = schema
	scopedDB, err := pgxpool.NewWithConfig(ctx, config)
	must(t, err)
	defer scopedDB.Close()
	must(t, migrations.Apply(ctx, scopedDB))
	store := database.Store{DB: scopedDB}
	nc, err := nats.Connect(natsURL)
	must(t, err)
	defer nc.Close()
	broker, err := messaging.Setup(ctx, nc, 8*time.Second)
	must(t, err)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		for _, name := range []string{"NIMBUS_JOBS", "NIMBUS_EVENTS", "NIMBUS_DEAD"} {
			_ = broker.JS.DeleteStream(cleanup, name)
		}
	}()
	ro, err := redis.ParseURL(redisURL)
	must(t, err)
	cache := redis.NewClient(ro)
	defer cache.Close()
	must(t, cache.Ping(ctx).Err())
	server := httptest.NewServer(gateway.Server{Store: store, Redis: cache, NATS: nc, Secret: "test-secret-at-least-32-characters", Origin: "http://localhost:3000", Shutdown: ctx}.Router())
	defer server.Close()

	password := "integration-password"
	address := schema + "@example.com"
	request := func(verb, path, token, key string, body any, want int) []byte {
		t.Helper()
		data, err := json.Marshal(body)
		must(t, err)
		req, err := http.NewRequestWithContext(ctx, verb, server.URL+path, bytes.NewReader(data))
		must(t, err)
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		response, err := server.Client().Do(req)
		must(t, err)
		defer response.Body.Close()
		raw, err := io.ReadAll(response.Body)
		must(t, err)
		if response.StatusCode != want {
			t.Fatalf("%s %s got %d, want %d, body %s", verb, path, response.StatusCode, want, raw)
		}
		return raw
	}
	login := func(email string) string {
		credentials := map[string]string{"email": email, "password": password}
		request("POST", "/api/v1/auth/register", "", "", credentials, 201)
		var response struct{ Token string }
		must(t, json.Unmarshal(request("POST", "/api/v1/auth/login", "", "", credentials, 200), &response))
		return response.Token
	}
	token := login(address)
	other := login("other-" + address)
	live, stopLive := context.WithCancel(ctx)
	defer stopLive()
	go func() { _ = messaging.Notify(live, nc, broker.Events) }()
	headers := http.Header{"Authorization": {"Bearer " + token}, "Origin": {"http://localhost:3000"}}
	socket, _, err := websocket.DefaultDialer.DialContext(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/ws/events", headers)
	must(t, err)
	defer socket.Close()
	// A message on the same connection's subscription confirms delivery readiness.
	must(t, nc.Flush())
	request("GET", "/api/v1/tasks", "", "", nil, 401)
	submit := func(name string, priority, retries int, key string, want int) database.Task {
		var tsk database.Task
		body := database.Submission{Name: name, Type: "simulation", Input: json.RawMessage(`{"seconds":2}`), Priority: priority, Timeout: 15, MaxRetries: retries}
		raw := request("POST", "/api/v1/tasks", token, key, body, want)
		if want != 409 {
			must(t, json.Unmarshal(raw, &tsk))
		}
		return tsk
	}
	low := submit("low", 0, 1, "low", 201)
	first := submit("critical", 3, 1, "high", 201)
	if repeat := submit("critical", 3, 1, "high", 200); repeat.ID != first.ID {
		t.Fatal("idempotency returned a new task")
	}
	submit("different request", 3, 1, "high", 409)
	request("GET", "/api/v1/tasks/"+low.ID.String(), other, "", nil, 404)
	request("POST", "/api/v1/tasks/"+low.ID.String()+"/cancel", token, "", nil, 200)

	service := registry.Service{Store: store}
	endpoint := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(registry.Auth("test-token")))
	pb.RegisterRegistryServer(grpcServer, service)
	go func() { _ = grpcServer.Serve(endpoint) }()
	defer grpcServer.Stop()
	conn, err := grpc.NewClient("passthrough:///integration", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return endpoint.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, resp any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return invoke(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer test-token"), method, req, resp, conn, opts...)
	}))
	must(t, err)
	defer conn.Close()
	client := pb.NewRegistryClient(conn)
	crashed := uuid.New()
	_, err = client.RegisterWorker(ctx, &pb.Registration{Id: crashed.String(), Slots: 1})
	must(t, err)
	otherJob := submit("lower priority", 1, 0, "less", 201)
	delayed, _, err := store.Submit(ctx, first.Owner, "delay", database.Submission{Name: "delayed", Type: "sha256", Input: json.RawMessage(`{"text":"later"}`), Priority: 3, Timeout: 15, Delay: 60})
	must(t, err)
	must(t, store.Dispatch(ctx, time.Minute, 10*time.Second, "priority"))
	stored, err := store.Get(ctx, first.Owner, otherJob.ID)
	must(t, err)
	if stored.State != task.Pending {
		t.Fatalf("lower priority reached %s", stored.State)
	}
	lost, err := store.Claim(ctx, first.ID, crashed, 250*time.Millisecond)
	must(t, err)
	deferred, err := store.Get(ctx, first.Owner, delayed.ID)
	must(t, err)
	if deferred.State != task.Pending {
		t.Fatal("delayed task was queued before eligibility")
	}
	if lost.Attempt == nil {
		t.Fatal("lease was not issued")
	}
	collision, err := store.Claim(ctx, first.ID, crashed, time.Second)
	must(t, err)
	if collision.Attempt != nil {
		t.Fatal("same-worker duplicate inherited the lease")
	}
	_, err = client.SendHeartbeat(ctx, &pb.Heartbeat{Id: crashed.String(), Active: 1, Cpu: 25, Memory: 35})
	must(t, err)
	eventually(t, ctx, func() bool {
		must(t, store.Recover(ctx))
		current, err := store.Get(ctx, first.Owner, first.ID)
		must(t, err)
		return current.State == task.Retrying
	})
	if err = store.Finish(ctx, first.ID, *lost.Attempt, crashed, json.RawMessage(`1`), ""); !errors.Is(err, database.ErrLease) {
		t.Fatalf("stale report: %v", err)
	}
	must(t, service.Sweep(ctx, 0))
	disconnected, err := client.GetWorkerStatus(ctx, &pb.WorkerID{Id: crashed.String()})
	must(t, err)
	if disconnected.Status != "OFFLINE" {
		t.Fatalf("expected offline, got %s", disconnected.Status)
	}
	if _, err = client.ReportTaskProgress(ctx, &pb.TaskProgress{Id: first.ID.String(), Attempt: lost.Attempt.String(), Worker: crashed.String(), Progress: 50}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("stale progress was accepted: %v", err)
	}

	workerCtx, stopWorkers := context.WithCancel(ctx)
	var workers sync.WaitGroup
	for range 2 {
		workers.Go(func() {
			if err := worker.Run(workerCtx, worker.Config{ID: uuid.New(), Slots: 1, Heartbeat: time.Second, Lease: 4 * time.Second, Store: store, Jobs: broker.Jobs, Registry: client}); err != nil {
				t.Error(err)
			}
		})
	}
	defer func() { stopWorkers(); workers.Wait() }()
	// Hold dispatch until the retry is eligible so both tasks execute in parallel.
	eventually(t, ctx, func() bool {
		var ready bool
		must(t, scopedDB.QueryRow(ctx, "SELECT available_at<=now() FROM tasks WHERE id=$1", first.ID).Scan(&ready))
		return ready
	})
	must(t, store.Dispatch(ctx, time.Minute, 10*time.Second, "priority"))
	for {
		published, err := messaging.RelayOne(ctx, store, broker.JS)
		must(t, err)
		if !published {
			break
		}
	}
	eventually(t, ctx, func() bool {
		var running int
		must(t, scopedDB.QueryRow(ctx, "SELECT count(*) FROM tasks WHERE status='RUNNING'").Scan(&running))
		return running == 2
	})
	eventually(t, ctx, func() bool {
		result, err := store.Get(ctx, first.Owner, first.ID)
		must(t, err)
		parallel, err := store.Get(ctx, first.Owner, otherJob.ID)
		must(t, err)
		return result.State == task.Completed && parallel.State == task.Completed && result.Progress == 100 && len(result.Result) > 0
	})
	// Republish after successful completion. The worker must acknowledge without starting again.
	_, err = broker.JS.Publish(ctx, "nimbus.jobs.execute", []byte(fmt.Sprintf(`{"id":%q}`, first.ID.String())))
	must(t, err)
	eventually(t, ctx, func() bool {
		info, err := broker.Jobs.Info(ctx)
		must(t, err)
		return info.NumPending == 0 && info.NumAckPending == 0
	})
	for {
		published, err := messaging.RelayOne(ctx, store, broker.JS)
		must(t, err)
		if !published {
			break
		}
	}
	must(t, socket.SetReadDeadline(time.Now().Add(5*time.Second)))
	for {
		var notification struct {
			TaskID uuid.UUID `json:"task_id"`
			Status string    `json:"status"`
		}
		must(t, socket.ReadJSON(&notification))
		if notification.TaskID == first.ID && notification.Status == "COMPLETED" {
			break
		}
	}
	var completed int
	must(t, scopedDB.QueryRow(ctx, "SELECT count(*) FROM task_events WHERE task_id=$1 AND kind='COMPLETED'", first.ID).Scan(&completed))
	if completed != 1 {
		t.Fatalf("logical completion count is %d", completed)
	}
	request("GET", "/api/v1/tasks/"+first.ID.String()+"/attempts", token, "", nil, 200)
	request("GET", "/api/v1/system/stats", token, "", nil, 200)
	if output := request("GET", "/metrics", "", "", nil, 200); !bytes.Contains(output, []byte("nimbus_tasks_completed_total 2")) {
		t.Fatalf("metrics missing durable completions")
	}
}
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func eventually(t *testing.T, ctx context.Context, check func() bool) {
	t.Helper()
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-ctx.Done():
			t.Fatal("condition not satisfied: ", ctx.Err())
		case <-ticker.C:
		}
	}
}
