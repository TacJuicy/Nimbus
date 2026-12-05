package registry

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	pb "nimbus/api/proto"
	"nimbus/internal/database"
)

type Service struct {
	pb.UnimplementedRegistryServer
	Store database.Store
}

func Auth(token string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, call grpc.UnaryHandler) (any, error) {
		values := metadata.ValueFromIncomingContext(ctx, "authorization")
		if len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte("Bearer "+token)) != 1 {
			return nil, status.Error(codes.Unauthenticated, "invalid service credential")
		}
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		result, err := call(ctx, req)
		if err != nil {
			slog.Warn("registry RPC", "method", info.FullMethod, "code", status.Code(err))
		}
		return result, err
	}
}

func workerRow(row pgx.Row) (*pb.Worker, error) {
	w := new(pb.Worker)
	return w, rpcError(row.Scan(&w.Id, &w.Status, &w.Slots, &w.Active))
}
func rpcError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, pgx.ErrNoRows):
		return status.Error(codes.NotFound, "worker not found")
	case errors.Is(err, database.ErrLease):
		return status.Error(codes.FailedPrecondition, "execution lease lost")
	default:
		slog.Error("registry persistence", "error", err)
		return status.Error(codes.Unavailable, "registry persistence unavailable")
	}
}
func (s Service) RegisterWorker(ctx context.Context, in *pb.Registration) (*pb.Worker, error) {
	if !validID(in.Id) || in.Slots < 1 || in.Slots > 128 {
		return nil, status.Error(codes.InvalidArgument, "invalid worker registration")
	}
	tx, err := s.Store.DB.Begin(ctx)
	if err != nil {
		return nil, rpcError(err)
	}
	defer tx.Rollback(ctx)
	w, err := workerRow(tx.QueryRow(ctx, `INSERT INTO workers(id,slots,status) VALUES($1,$2,'IDLE')
 ON CONFLICT(id) DO UPDATE SET last_heartbeat=now() WHERE workers.slots=excluded.slots AND workers.status<>'OFFLINE'
 RETURNING id::text,status,slots,active`, in.Id, in.Slots))
	if err != nil {
		return nil, err
	}
	err = database.Enqueue(ctx, tx, "nimbus.events.worker", map[string]any{"kind": "registered", "worker_id": in.Id})
	if err != nil {
		return nil, rpcError(err)
	}
	return w, rpcError(tx.Commit(ctx))
}
func (s Service) DeregisterWorker(ctx context.Context, in *pb.WorkerID) (*pb.Worker, error) {
	return s.transition(ctx, in.Id, "OFFLINE", "disconnected")
}
func (s Service) DrainWorker(ctx context.Context, in *pb.WorkerID) (*pb.Worker, error) {
	return s.transition(ctx, in.Id, "DRAINING", "draining")
}
func (s Service) transition(ctx context.Context, id, next, kind string) (*pb.Worker, error) {
	if !validID(id) {
		return nil, status.Error(codes.InvalidArgument, "invalid worker ID")
	}
	tx, err := s.Store.DB.Begin(ctx)
	if err != nil {
		return nil, rpcError(err)
	}
	defer tx.Rollback(ctx)
	w, err := workerRow(tx.QueryRow(ctx, `UPDATE workers SET status=$2,active=CASE WHEN $2='OFFLINE' THEN 0 ELSE active END
 WHERE id=$1 AND ($2='OFFLINE' OR status IN ('IDLE','BUSY','DRAINING')) RETURNING id::text,status,slots,active`, id, next))
	if err != nil {
		return nil, err
	}
	if err = database.Enqueue(ctx, tx, "nimbus.events.worker", map[string]any{"kind": kind, "worker_id": id}); err != nil {
		return nil, rpcError(err)
	}
	return w, rpcError(tx.Commit(ctx))
}
func (s Service) SendHeartbeat(ctx context.Context, in *pb.Heartbeat) (*pb.Worker, error) {
	if !validID(in.Id) || in.Active < 0 || !percentage(in.Cpu) || !percentage(in.Memory) {
		return nil, status.Error(codes.InvalidArgument, "invalid heartbeat")
	}
	return workerRow(s.Store.DB.QueryRow(ctx, `UPDATE workers SET last_heartbeat=now(),active=$2,cpu=$3,memory=$4,
 status=CASE WHEN status='DRAINING' THEN status WHEN $2=0 THEN 'IDLE' ELSE 'BUSY' END
 WHERE id=$1 AND status<>'OFFLINE' AND $2<=slots RETURNING id::text,status,slots,active`, in.Id, in.Active, in.Cpu, in.Memory))
}
func (s Service) GetWorkerStatus(ctx context.Context, in *pb.WorkerID) (*pb.Worker, error) {
	if !validID(in.Id) {
		return nil, status.Error(codes.InvalidArgument, "invalid worker ID")
	}
	return workerRow(s.Store.DB.QueryRow(ctx, "SELECT id::text,status,slots,active FROM workers WHERE id=$1", in.Id))
}
func (s Service) ReportTaskProgress(ctx context.Context, in *pb.TaskProgress) (*pb.Worker, error) {
	id, attempt, worker, err := executionIDs(in.Id, in.Attempt, in.Worker)
	if err != nil {
		return nil, err
	}
	if in.Progress < 0 || in.Progress > 100 {
		return nil, status.Error(codes.InvalidArgument, "invalid progress")
	}
	if err = s.Store.Progress(ctx, id, attempt, worker, int(in.Progress)); err != nil {
		return nil, rpcError(err)
	}
	return &pb.Worker{Id: in.Worker}, nil
}
func (s Service) ReportTaskResult(ctx context.Context, in *pb.TaskResult) (*pb.Worker, error) {
	id, attempt, worker, err := executionIDs(in.Id, in.Attempt, in.Worker)
	if err != nil {
		return nil, err
	}
	if (len(in.Result) > 0 && !json.Valid(in.Result)) || (len(in.Result) == 0 && in.Error == "") || len(in.Error) > 1000 {
		return nil, status.Error(codes.InvalidArgument, "invalid result")
	}
	if err = s.Store.Finish(ctx, id, attempt, worker, in.Result, in.Error); err != nil {
		return nil, rpcError(err)
	}
	return &pb.Worker{Id: in.Worker}, nil
}
func (s Service) Sweep(ctx context.Context, ttl time.Duration) error {
	tx, err := s.Store.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `UPDATE workers SET status='UNHEALTHY' WHERE status IN ('IDLE','BUSY','DRAINING')
 AND last_heartbeat<=now()-$1*interval '1 millisecond' RETURNING id`, ttl.Milliseconds())
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err = database.Enqueue(ctx, tx, "nimbus.events.worker", map[string]any{"kind": "disconnected", "worker_id": id}); err != nil {
			return err
		}
	}
	if _, err = tx.Exec(ctx, `UPDATE workers SET status='OFFLINE',active=0 WHERE status='UNHEALTHY'
 AND last_heartbeat<=now()-$1*interval '1 millisecond'`, 2*ttl.Milliseconds()); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func validID(id string) bool    { _, err := uuid.Parse(id); return err == nil }
func percentage(n float64) bool { return !math.IsNaN(n) && n >= 0 && n <= 100 }
func executionIDs(id, attempt, worker string) (uuid.UUID, uuid.UUID, uuid.UUID, error) {
	a, e1 := uuid.Parse(id)
	b, e2 := uuid.Parse(attempt)
	c, e3 := uuid.Parse(worker)
	if e1 != nil || e2 != nil || e3 != nil {
		return a, b, c, status.Error(codes.InvalidArgument, "invalid execution identifiers")
	}
	return a, b, c, nil
}
