package tests

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	pb "nimbus/api/proto"
	"nimbus/internal/autoscaler"
	"nimbus/internal/database"
	"nimbus/internal/messaging"
	"nimbus/internal/registry"
	"nimbus/internal/task"
	"nimbus/internal/worker"
	"nimbus/migrations"
)

const processToken = "native-test-token"

func TestNativeWorkerProcess(t *testing.T) {
	id := os.Getenv("NIMBUS_NATIVE_TEST_WORKER")
	if id == "" {
		t.Skip("subprocess entry point")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _, _ = io.Copy(io.Discard, os.Stdin); cancel() }()
	db, err := pgxpool.New(ctx, os.Getenv("NIMBUS_NATIVE_TEST_DB"))
	must(t, err)
	defer db.Close()
	nc, err := nats.Connect(os.Getenv("NIMBUS_TEST_NATS_URL"))
	must(t, err)
	defer nc.Close()
	broker, err := messaging.Setup(ctx, nc, 8*time.Second)
	must(t, err)
	conn, err := grpc.NewClient(os.Getenv("NIMBUS_NATIVE_TEST_REGISTRY"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, resp any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+processToken)
			return invoke(ctx, method, req, resp, conn, opts...)
		}))
	must(t, err)
	defer conn.Close()
	must(t, worker.Run(ctx, worker.Config{ID: uuid.MustParse(id), Slots: 1, Heartbeat: time.Second, Lease: 4 * time.Second,
		Store: database.Store{DB: db}, Jobs: broker.Jobs, Registry: pb.NewRegistryClient(conn)}))
}

type child struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	done  chan error
}
type processTarget struct {
	env     []string
	workers map[uuid.UUID]child
}

func (p *processTarget) Replicas(context.Context) (int, error) { return len(p.workers), nil }
func (p *processTarget) Scale(ctx context.Context, count int) error {
	for len(p.workers) > count {
		for id, worker := range p.workers {
			if err := worker.stdin.Close(); err != nil {
				return err
			}
			select {
			case err := <-worker.done:
				if err != nil {
					return err
				}
			case <-ctx.Done():
				return ctx.Err()
			}
			delete(p.workers, id)
			break
		}
	}
	for len(p.workers) < count {
		id := uuid.New()
		cmd := exec.Command(os.Args[0], "-test.run=^TestNativeWorkerProcess$")
		cmd.Env = append(append([]string{}, p.env...), "NIMBUS_NATIVE_TEST_WORKER="+id.String())
		cmd.Stdout = os.Stderr
		cmd.Stderr = os.Stderr
		input, err := cmd.StdinPipe()
		if err != nil {
			return err
		}
		if err = cmd.Start(); err != nil {
			return err
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		p.workers[id] = child{cmd, input, done}
	}
	return nil
}
func (p *processTarget) kill(id uuid.UUID) error {
	child := p.workers[id]
	if err := child.cmd.Process.Kill(); err != nil {
		return err
	}
	<-child.done
	delete(p.workers, id)
	return nil
}
func TestNativeCrashAndScaling(t *testing.T) {
	dsn, natsURL := os.Getenv("NIMBUS_TEST_DATABASE_URL"), os.Getenv("NIMBUS_TEST_NATS_URL")
	if dsn == "" || natsURL == "" {
		t.Skip("set dedicated integration endpoints")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	base, err := pgxpool.New(ctx, dsn)
	must(t, err)
	defer base.Close()
	schema := "chaos_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = base.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	defer base.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	address, err := url.Parse(dsn)
	must(t, err)
	query := address.Query()
	query.Set("search_path", schema)
	address.RawQuery = query.Encode()
	db, err := pgxpool.New(ctx, address.String())
	must(t, err)
	defer db.Close()
	must(t, migrations.Apply(ctx, db))
	store := database.Store{DB: db}
	owner := uuid.New()
	_, err = db.Exec(ctx, "INSERT INTO users(id,email,password_hash) VALUES($1,'chaos@example.com','test')", owner)
	must(t, err)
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
	server := grpc.NewServer(grpc.UnaryInterceptor(registry.Auth(processToken)))
	service := registry.Service{Store: store}
	pb.RegisterRegistryServer(server, service)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	target := &processTarget{env: append(os.Environ(), "NIMBUS_NATIVE_TEST_DB="+address.String(), "NIMBUS_NATIVE_TEST_REGISTRY="+listener.Addr().String()), workers: make(map[uuid.UUID]child)}
	defer func() {
		for id := range target.workers {
			_ = target.kill(id)
		}
	}()
	c := autoscaler.Controller{Store: store, Target: target, Policy: autoscaler.Policy{Min: 1, Max: 3, Slots: 1, TargetBacklog: 1, HighCPU: 80, Cooldown: 250 * time.Millisecond}}
	must(t, c.Tick(ctx))
	eventually(t, ctx, func() bool {
		var active int
		must(t, db.QueryRow(ctx, "SELECT count(*) FROM workers WHERE status='IDLE'").Scan(&active))
		return active == 1
	})
	submit := func(name, kind, body string) database.Task {
		item, _, err := store.Submit(ctx, owner, name, database.Submission{Name: name, Type: kind, Input: json.RawMessage(body), Timeout: 20, MaxRetries: 2})
		must(t, err)
		return item
	}
	timed := submit("crash", "simulation", `{"seconds":4}`)
	schedule := func() {
		must(t, service.Sweep(ctx, 3*time.Second))
		must(t, store.Recover(ctx))
		must(t, store.Dispatch(ctx, time.Minute, 3*time.Second, "priority"))
		for {
			more, err := messaging.RelayOne(ctx, store, broker.JS)
			must(t, err)
			if !more {
				break
			}
		}
	}
	var lost database.Task
	eventually(t, ctx, func() bool {
		schedule()
		lost, err = store.Get(ctx, owner, timed.ID)
		must(t, err)
		return lost.State == task.Running && lost.Progress >= 25
	})
	killedAt := time.Now()
	must(t, target.kill(*lost.Worker))
	must(t, c.Tick(ctx))
	var recovered database.Task
	eventually(t, ctx, func() bool {
		schedule()
		recovered, err = store.Get(ctx, owner, timed.ID)
		must(t, err)
		return recovered.State == task.Completed
	})
	if recovered.Retries != 1 || *recovered.Worker == *lost.Worker {
		t.Fatal("task did not recover on a new worker")
	}
	t.Logf("worker kill to durable task completion: %s", time.Since(killedAt))
	for _, name := range []string{"burst-one", "burst-two", "burst-three"} {
		submit(name, "simulation", `{"seconds":2}`)
	}
	burst := time.Now()
	must(t, c.Tick(ctx))
	eventually(t, ctx, func() bool {
		var ready int
		must(t, db.QueryRow(ctx, "SELECT count(*) FROM workers WHERE status IN ('IDLE','BUSY')").Scan(&ready))
		return ready == 3
	})
	t.Logf("burst submission to three registered workers: %s", time.Since(burst))
	eventually(t, ctx, func() bool {
		schedule()
		var count int
		must(t, db.QueryRow(ctx, "SELECT count(*) FROM tasks WHERE status='COMPLETED'").Scan(&count))
		return count == 4
	})
	idle := time.Now()
	eventually(t, ctx, func() bool {
		must(t, c.Tick(ctx))
		return len(target.workers) == 1
	})
	t.Logf("backlog completion to one worker after drain: %s", time.Since(idle))
	var drained int
	must(t, db.QueryRow(ctx, "SELECT count(*) FROM workers WHERE status='OFFLINE'").Scan(&drained))
	if drained != 3 {
		t.Fatalf("expected crashed worker and two drained workers offline, got %d", drained)
	}
}
