package database

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"nimbus/internal/task"
)

var ErrConflict = errors.New("task state or idempotency key conflicts")
var ErrLease = errors.New("execution lease no longer owned")

type Store struct{ DB *pgxpool.Pool }
type Task struct {
	ID         uuid.UUID       `json:"id"`
	Owner      uuid.UUID       `json:"user_id"`
	Name       string          `json:"name"`
	Type       string          `json:"type"`
	Input      json.RawMessage `json:"input"`
	Priority   int             `json:"priority"`
	State      task.State      `json:"status"`
	Timeout    int             `json:"timeout_seconds"`
	MaxRetries int             `json:"max_retries"`
	Retries    int             `json:"retry_count"`
	Created    time.Time       `json:"created_at"`
	Available  time.Time       `json:"available_at"`
	Started    *time.Time      `json:"started_at"`
	Completed  *time.Time      `json:"completed_at"`
	Worker     *uuid.UUID      `json:"worker_id"`
	Attempt    *uuid.UUID      `json:"attempt_id"`
	Progress   int             `json:"progress"`
	Result     json.RawMessage `json:"result"`
	Error      *string         `json:"error"`
	DurationMS *float64        `json:"execution_duration_ms"`
}
type Submission struct {
	Name       string          `json:"name" binding:"required,max=120"`
	Type       string          `json:"type" binding:"required,max=32"`
	Input      json.RawMessage `json:"input" binding:"required"`
	Priority   int             `json:"priority" binding:"min=0,max=3"`
	Timeout    int             `json:"timeout_seconds" binding:"required,min=1,max=3600"`
	MaxRetries int             `json:"max_retries" binding:"min=0,max=10"`
	Delay      int             `json:"delay_seconds" binding:"min=0,max=86400"`
}

const fields = "id,user_id,name,type,input,priority,status,timeout_seconds,max_retries,retry_count,created_at,available_at,started_at,completed_at,worker_id,attempt_id,progress,result,error,extract(epoch from (completed_at-started_at))::float8*1000"

func scan(row pgx.Row) (Task, error) {
	var t Task
	err := row.Scan(&t.ID, &t.Owner, &t.Name, &t.Type, &t.Input, &t.Priority, &t.State, &t.Timeout, &t.MaxRetries, &t.Retries, &t.Created, &t.Available, &t.Started, &t.Completed, &t.Worker, &t.Attempt, &t.Progress, &t.Result, &t.Error, &t.DurationMS)
	return t, err
}

func (s Store) Submit(ctx context.Context, owner uuid.UUID, key string, in Submission) (Task, bool, error) {
	// Normalize object ordering before comparing requests sharing a key.
	var normalized any
	decoder := json.NewDecoder(bytes.NewReader(in.Input))
	decoder.UseNumber()
	if err := decoder.Decode(&normalized); err != nil {
		return Task{}, false, err
	}
	canonical, err := json.Marshal(normalized)
	if err != nil {
		return Task{}, false, err
	}
	hashInput := in
	hashInput.Input = canonical
	fingerprint, err := json.Marshal(hashInput)
	if err != nil {
		return Task{}, false, err
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(fingerprint))
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return Task{}, false, err
	}
	defer tx.Rollback(ctx)
	t, err := scan(tx.QueryRow(ctx, `INSERT INTO tasks
  (id,user_id,idempotency_key,request_hash,name,type,input,priority,status,timeout_seconds,max_retries,available_at)
  VALUES ($1,$2,nullif($3,''),$4,$5,$6,$7,$8,'PENDING',$9,$10,now()+$11*interval '1 second')
  ON CONFLICT (user_id,idempotency_key) DO NOTHING RETURNING `+fields,
		uuid.New(), owner, key, hash, in.Name, in.Type, in.Input, in.Priority, in.Timeout, in.MaxRetries, in.Delay))
	if errors.Is(err, pgx.ErrNoRows) && key != "" {
		var existing string
		err = tx.QueryRow(ctx, "SELECT request_hash FROM tasks WHERE user_id=$1 AND idempotency_key=$2", owner, key).Scan(&existing)
		if err != nil {
			return Task{}, false, err
		}
		if existing != hash {
			return Task{}, false, ErrConflict
		}
		t, err = scan(tx.QueryRow(ctx, "SELECT "+fields+" FROM tasks WHERE user_id=$1 AND idempotency_key=$2", owner, key))
		return t, false, err
	}
	if err != nil {
		return Task{}, false, err
	}
	if err = event(ctx, tx, t, "submitted"); err != nil {
		return Task{}, false, err
	}
	return t, true, tx.Commit(ctx)
}

func (s Store) Get(ctx context.Context, owner, id uuid.UUID) (Task, error) {
	return scan(s.DB.QueryRow(ctx, "SELECT "+fields+" FROM tasks WHERE user_id=$1 AND id=$2", owner, id))
}
func (s Store) List(ctx context.Context, owner uuid.UUID, status, search string, limit, offset int) ([]Task, error) {
	rows, err := s.DB.Query(ctx, "SELECT "+fields+` FROM tasks WHERE user_id=$1 AND ($2='' OR status=$2)
 AND ($3='' OR strpos(lower(name),lower($3))>0) ORDER BY created_at DESC,id DESC LIMIT $4 OFFSET $5`, owner, status, search, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tasks := []Task{}
	for rows.Next() {
		t, err := scan(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

func Enqueue(ctx context.Context, tx pgx.Tx, subject string, data any) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "INSERT INTO outbox_events(subject,payload) VALUES($1,$2)", subject, payload)
	return err
}
func event(ctx context.Context, tx pgx.Tx, t Task, kind string) error {
	data := map[string]any{"task_id": t.ID, "user_id": t.Owner, "kind": kind, "status": t.State, "progress": t.Progress, "worker_id": t.Worker, "attempt_id": t.Attempt, "error": t.Error}
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, "INSERT INTO task_events(task_id,kind,data) VALUES($1,$2,$3)", t.ID, kind, payload); err != nil {
		return err
	}
	return Enqueue(ctx, tx, "nimbus.events.task", data)
}

func (s Store) Change(ctx context.Context, owner, id uuid.UUID, next task.State) (Task, error) {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return Task{}, err
	}
	defer tx.Rollback(ctx)
	t, err := scan(tx.QueryRow(ctx, "SELECT "+fields+" FROM tasks WHERE id=$1 AND user_id=$2 FOR UPDATE", id, owner))
	if err != nil {
		return t, err
	}
	if t.State == next && next == task.Cancelled {
		return t, nil
	}
	if !t.State.Allows(next) {
		return t, ErrConflict
	}
	var sql string
	switch next {
	case task.Cancelled:
		if t.State == task.Running {
			if err = closeAttempt(ctx, tx, t, "CANCELLED", "cancelled by user"); err != nil {
				return t, err
			}
		}
		sql = "status='CANCELLED', completed_at=now(), lease_until=NULL"
	case task.Retrying:
		sql = "status='RETRYING', available_at=now(), retry_count=0, progress=0, worker_id=NULL, attempt_id=NULL, lease_until=NULL, started_at=NULL, completed_at=NULL, result=NULL, error=NULL"
	default:
		return t, ErrConflict
	}
	t, err = scan(tx.QueryRow(ctx, "UPDATE tasks SET "+sql+" WHERE id=$1 RETURNING "+fields, id))
	if err != nil {
		return t, err
	}
	if err = event(ctx, tx, t, string(next)); err != nil {
		return t, err
	}
	return t, tx.Commit(ctx)
}

func (s Store) Dispatch(ctx context.Context, age, workerTTL time.Duration, policy string) error {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(715522103)"); err != nil {
		return err
	}
	var capacity int
	err = tx.QueryRow(ctx, `SELECT greatest(0,
 (SELECT coalesce(sum(slots),0) FROM workers WHERE status IN ('IDLE','BUSY') AND last_heartbeat>now()-$1*interval '1 millisecond')
 -(SELECT count(*) FROM tasks WHERE status IN ('QUEUED','RUNNING')))`, workerTTL.Milliseconds()).Scan(&capacity)
	if err != nil {
		return err
	}
	order := "created_at,id"
	if policy != "fifo" {
		order = "least(3,priority+floor(extract(epoch from (now()-available_at))/$2)) DESC,created_at,id"
	}
	var rows pgx.Rows
	if policy == "fifo" {
		// FIFO has a single bind parameter.
		rows, err = tx.Query(ctx, `SELECT id FROM tasks WHERE status IN ('PENDING','RETRYING') AND available_at<=now()
 ORDER BY created_at,id LIMIT $1 FOR UPDATE SKIP LOCKED`, min(capacity, 64))
	} else {
		rows, err = tx.Query(ctx, `SELECT id FROM tasks WHERE status IN ('PENDING','RETRYING') AND available_at<=now()
 ORDER BY `+order+" LIMIT $1 FOR UPDATE SKIP LOCKED", min(capacity, 64), max(age.Seconds(), 1))
	}
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return err
	}
	for _, id := range ids {
		t, err := scan(tx.QueryRow(ctx, "UPDATE tasks SET status='QUEUED' WHERE id=$1 RETURNING "+fields, id))
		if err != nil {
			return err
		}
		if err = Enqueue(ctx, tx, "nimbus.jobs.execute", map[string]any{"id": id}); err != nil {
			return err
		}
		if err = event(ctx, tx, t, "queued"); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s Store) Claim(ctx context.Context, id, worker uuid.UUID, lease time.Duration) (Task, error) {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return Task{}, err
	}
	defer tx.Rollback(ctx)
	t, err := scan(tx.QueryRow(ctx, "SELECT "+fields+" FROM tasks WHERE id=$1 FOR UPDATE", id))
	if err != nil {
		return t, err
	}
	if t.State != task.Queued {
		t.Attempt = nil
		return t, nil
	}
	var status string
	if err = tx.QueryRow(ctx, "SELECT status FROM workers WHERE id=$1 FOR UPDATE", worker).Scan(&status); err != nil {
		return t, err
	}
	if status != "IDLE" && status != "BUSY" {
		return Task{}, ErrConflict
	}
	attempt := uuid.New()
	t, err = scan(tx.QueryRow(ctx, `UPDATE tasks SET status='RUNNING',worker_id=$2,attempt_id=$3,started_at=now(),
 lease_until=now()+$4*interval '1 millisecond',progress=0,error=NULL WHERE id=$1 RETURNING `+fields, id, worker, attempt, lease.Milliseconds()))
	if err != nil {
		return t, err
	}
	if _, err = tx.Exec(ctx, "INSERT INTO task_attempts(id,task_id,worker_id) VALUES($1,$2,$3)", attempt, id, worker); err != nil {
		return t, err
	}
	if err = event(ctx, tx, t, "started"); err != nil {
		return t, err
	}
	return t, tx.Commit(ctx)
}

func (s Store) Renew(ctx context.Context, id, attempt, worker uuid.UUID, lease time.Duration) error {
	result, err := s.DB.Exec(ctx, `UPDATE tasks SET lease_until=now()+$4*interval '1 millisecond'
 WHERE id=$1 AND attempt_id=$2 AND worker_id=$3 AND status='RUNNING' AND lease_until>now()`, id, attempt, worker, lease.Milliseconds())
	if err == nil && result.RowsAffected() == 0 {
		return ErrLease
	}
	return err
}
func (s Store) Progress(ctx context.Context, id, attempt, worker uuid.UUID, value int) error {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	t, err := scan(tx.QueryRow(ctx, `UPDATE tasks SET progress=greatest(progress,$4) WHERE id=$1 AND attempt_id=$2 AND worker_id=$3
 AND status='RUNNING' AND lease_until>now() RETURNING `+fields, id, attempt, worker, value))
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLease
	}
	if err != nil {
		return err
	}
	if err = event(ctx, tx, t, "progress"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s Store) Finish(ctx context.Context, id, attempt, worker uuid.UUID, result json.RawMessage, failure string) error {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	t, err := scan(tx.QueryRow(ctx, "SELECT "+fields+" FROM tasks WHERE id=$1 AND attempt_id=$2 AND worker_id=$3 AND status='RUNNING' AND lease_until>now() FOR UPDATE", id, attempt, worker))
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLease
	}
	if err != nil {
		return err
	}
	if err = finish(ctx, tx, t, result, failure); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func closeAttempt(ctx context.Context, tx pgx.Tx, t Task, outcome, failure string) error {
	_, err := tx.Exec(ctx, "UPDATE task_attempts SET completed_at=now(),outcome=$2,error=nullif($3,'') WHERE id=$1", t.Attempt, outcome, failure)
	return err
}
func finish(ctx context.Context, tx pgx.Tx, t Task, result json.RawMessage, failure string) error {
	next := task.Completed
	delay := 0.0
	retries := t.Retries
	if failure != "" {
		next = task.Failed
		if retries < t.MaxRetries {
			next = task.Retrying
			delay = float64(int64(1) << retries)
			retries++
		}
	}
	if err := closeAttempt(ctx, tx, t, string(next), failure); err != nil {
		return err
	}
	t, err := scan(tx.QueryRow(ctx, `UPDATE tasks SET status=$2,retry_count=$3,
 available_at=now()+($4::float8*(0.75+random()*0.5))*interval '1 second',
 completed_at=CASE WHEN $2='RETRYING' THEN NULL ELSE now() END,
 progress=CASE WHEN $2='COMPLETED' THEN 100 ELSE progress END, result=$5,error=nullif($6,''),lease_until=NULL
 WHERE id=$1 RETURNING `+fields, t.ID, next, retries, delay, result, failure))
	if err != nil {
		return err
	}
	if err = event(ctx, tx, t, string(next)); err != nil {
		return err
	}
	if next == task.Failed {
		return Enqueue(ctx, tx, "nimbus.dead.task", map[string]any{"id": t.ID, "attempt_id": t.Attempt, "error": failure})
	}
	return nil
}

func (s Store) Recover(ctx context.Context) error {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, "SELECT "+fields+" FROM tasks WHERE status='RUNNING' AND lease_until<=now() ORDER BY lease_until LIMIT 32 FOR UPDATE SKIP LOCKED")
	if err != nil {
		return err
	}
	tasks, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Task, error) { return scan(row) })
	if err != nil {
		return err
	}
	for _, t := range tasks {
		if err = finish(ctx, tx, t, nil, "worker execution lease expired"); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// JSONRows is used for read projections whose SQL is defined by the caller.
func (s Store) JSONRows(ctx context.Context, sql string, args ...any) ([]json.RawMessage, error) {
	rows, err := s.DB.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[json.RawMessage])
}
