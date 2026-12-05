package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	pb "nimbus/api/proto"
	"nimbus/internal/database"
	"nimbus/internal/executor"
	"nimbus/internal/task"
)

type Config struct {
	ID               uuid.UUID
	Slots            int
	Heartbeat, Lease time.Duration
	Store            database.Store
	Jobs             jetstream.Consumer
	Registry         pb.RegistryClient
}

func Run(ctx context.Context, c Config) error {
	registration, cancel := context.WithTimeout(ctx, 5*time.Second)
	_, err := c.Registry.RegisterWorker(registration, &pb.Registration{Id: c.ID.String(), Slots: int32(c.Slots)})
	cancel()
	if err != nil {
		return err
	}
	// Receiving and execution have separate lifetimes. Termination stops intake first.
	receiving, stopReceiving := context.WithCancel(ctx)
	defer stopReceiving()
	execution, stopExecution := context.WithCancel(context.WithoutCancel(ctx))
	defer stopExecution()
	var active atomic.Int32
	var pool sync.WaitGroup
	for i := 0; i < c.Slots; i++ {
		pool.Go(func() { consume(receiving, execution, c, &active) })
	}
	drained := make(chan struct{})
	go func() { pool.Wait(); close(drained) }()
	ticker := time.NewTicker(c.Heartbeat)
	defer ticker.Stop()
	sample := newSampler()
	var runErr error
control:
	for {
		select {
		case <-ctx.Done():
			break control
		case <-ticker.C:
			cpu, memory := sample.usage()
			rpc, cancel := context.WithTimeout(ctx, 3*time.Second)
			w, err := c.Registry.SendHeartbeat(rpc, &pb.Heartbeat{Id: c.ID.String(), Active: active.Load(), Cpu: cpu, Memory: memory})
			cancel()
			if err != nil {
				slog.Warn("worker heartbeat", "worker_id", c.ID, "error", err)
				if status.Code(err) == codes.NotFound {
					runErr = err
					break control
				}
				continue
			}
			if w.Status == "DRAINING" {
				break control
			}
		}
	}
	stopReceiving()
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 25*time.Second)
	defer cancel()
	rpc, finish := context.WithTimeout(shutdown, 3*time.Second)
	_, _ = c.Registry.DrainWorker(rpc, &pb.WorkerID{Id: c.ID.String()})
	finish()
	select {
	case <-drained:
	case <-shutdown.Done():
		stopExecution()
		<-drained
	}
	rpc, finish = context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	_, err = c.Registry.DeregisterWorker(rpc, &pb.WorkerID{Id: c.ID.String()})
	finish()
	if err != nil {
		slog.Warn("worker deregistration", "worker_id", c.ID, "error", err)
	}
	return runErr
}

func consume(receiving, execution context.Context, c Config, active *atomic.Int32) {
	for receiving.Err() == nil {
		batch, err := c.Jobs.Fetch(1, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			if !pause(receiving, time.Second) {
				return
			}
			continue
		}
		for msg := range batch.Messages() {
			if receiving.Err() != nil {
				_ = msg.Nak()
				return
			}
			active.Add(1)
			execute(execution, c, msg)
			active.Add(-1)
		}
		if batch.Error() != nil && !pause(receiving, time.Second) {
			return
		}
	}
}
func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
func execute(ctx context.Context, c Config, msg jetstream.Msg) {
	var payload struct {
		ID uuid.UUID `json:"id"`
	}
	if json.Unmarshal(msg.Data(), &payload) != nil || payload.ID == uuid.Nil {
		slog.Error("discarding invalid internal task message")
		_ = msg.Term()
		return
	}
	rpc, cancel := context.WithTimeout(ctx, 4*time.Second)
	t, err := c.Store.Claim(rpc, payload.ID, c.ID, c.Lease)
	cancel()
	if err != nil {
		_ = msg.NakWithDelay(time.Second)
		return
	}
	if t.State != task.Running {
		acknowledge(ctx, msg)
		return
	}
	if t.Worker == nil || *t.Worker != c.ID || t.Attempt == nil {
		_ = msg.NakWithDelay(time.Second)
		return
	}
	// Only the goroutine that received a new claim may execute.
	attempt := *t.Attempt
	log := slog.With("task_id", t.ID, "attempt_id", attempt, "worker_id", c.ID)
	job, stopJob := context.WithTimeout(ctx, time.Duration(t.Timeout)*time.Second)
	defer stopJob()
	keepAlive, stopKeepAlive := context.WithCancel(ctx)
	defer stopKeepAlive()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(c.Lease / 4)
		defer ticker.Stop()
		for {
			select {
			case <-keepAlive.Done():
				return
			case <-ticker.C:
				rpc, cancel := context.WithTimeout(keepAlive, min(3*time.Second, c.Lease/4))
				err := c.Store.Renew(rpc, t.ID, attempt, c.ID, c.Lease)
				cancel()
				if err != nil {
					log.Warn("lease renewal", "error", err)
					stopJob()
					return
				}
				if err = msg.InProgress(); err != nil {
					log.Warn("broker acknowledgement extension", "error", err)
				}
			}
		}
	}()
	result, runErr := executor.Run(job, t.Type, t.Input, func(value int) error {
		rpc, cancel := context.WithTimeout(job, 3*time.Second)
		defer cancel()
		_, err := c.Registry.ReportTaskProgress(rpc, &pb.TaskProgress{Id: t.ID.String(), Attempt: attempt.String(), Worker: c.ID.String(), Progress: int32(value)})
		return err
	})
	if runErr == nil {
		runErr = job.Err()
	}
	var body []byte
	if runErr == nil {
		body, runErr = json.Marshal(result)
	}
	if ctx.Err() != nil {
		stopKeepAlive()
		<-stopped
		_ = msg.NakWithDelay(time.Second)
		return
	}
	request := &pb.TaskResult{Id: t.ID.String(), Attempt: attempt.String(), Worker: c.ID.String(), Result: body}
	if runErr != nil {
		request.Error = runErr.Error()
	}
	for retry := 0; retry < 3; retry++ {
		rpc, cancel := context.WithTimeout(ctx, 4*time.Second)
		_, err = c.Registry.ReportTaskResult(rpc, request)
		cancel()
		if err == nil || status.Code(err) == codes.FailedPrecondition {
			break
		}
		if !pause(ctx, time.Duration(retry+1)*200*time.Millisecond) {
			break
		}
	}
	stopKeepAlive()
	<-stopped
	if err == nil {
		log.Info("execution recorded", "failure", request.Error)
		acknowledge(ctx, msg)
		return
	}
	if !errors.Is(err, context.Canceled) {
		log.Warn("execution result rejected", "error", err)
	}
	_ = msg.NakWithDelay(time.Second)
}
func acknowledge(ctx context.Context, msg jetstream.Msg) {
	rpc, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := msg.DoubleAck(rpc); err != nil {
		slog.Warn("task acknowledgement", "error", err)
	}
}
