package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type account struct{ ID, Token string }
type client struct {
	http *http.Client
	base string
}

func (c client) post(ctx context.Context, path, token string, body any, target any) error {
	encoded, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", c.base+"/api/v1"+path, bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Idempotency-Key", uuid.NewString())
	}
	response, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode >= 300 {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 2048))
		return fmt.Errorf("%s returned %d: %s", path, response.StatusCode, message)
	}
	return json.NewDecoder(response.Body).Decode(target)
}

type durations struct {
	Mean float64 `json:"mean_ms"`
	P95  float64 `json:"p95_ms"`
	P99  float64 `json:"p99_ms"`
}

func apiLatency(values []float64) durations {
	if len(values) == 0 {
		return durations{}
	}
	sort.Float64s(values)
	var total float64
	for _, v := range values {
		total += v
	}
	index := func(percent int) int { return (percent*len(values)+99)/100 - 1 }
	return durations{total / float64(len(values)), values[index(95)], values[index(99)]}
}
func run(ctx context.Context, url, dsn string, count, concurrency, users int) error {
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	c := client{http: &http.Client{Timeout: 15 * time.Second}, base: url}
	accounts := make([]account, users)
	owners := make([]string, users)
	marker := uuid.NewString()
	for i := range accounts {
		payload := map[string]string{"email": fmt.Sprintf("load-%d-%s@example.com", i, marker), "password": "load-test-password-012345"}
		if err = c.post(ctx, "/auth/register", "", payload, &accounts[i]); err != nil {
			return err
		}
		if err = c.post(ctx, "/auth/login", "", payload, &accounts[i]); err != nil {
			return err
		}
		owners[i] = accounts[i].ID
	}
	started := time.Now()
	type sample struct {
		ms  float64
		err error
	}
	completed := make(chan sample, concurrency)
	jobs := make(chan int)
	var pool sync.WaitGroup
	for range concurrency {
		pool.Go(func() {
			for i := range jobs {
				start := time.Now()
				var response struct{ ID string }
				err := c.post(ctx, "/tasks", accounts[i%users].Token, map[string]any{
					"name": fmt.Sprintf("benchmark-%d", i), "type": "sha256", "input": map[string]string{"text": marker},
					"priority": 1, "timeout_seconds": 30, "max_retries": 2,
				}, &response)
				completed <- sample{float64(time.Since(start).Microseconds()) / 1000, err}
			}
		})
	}
	go func() {
		defer close(jobs)
		for i := range count {
			select {
			case <-ctx.Done():
				return
			case jobs <- i:
			}
		}
	}()
	go func() { pool.Wait(); close(completed) }()
	latencies := make([]float64, 0, count)
	var firstError string
	for result := range completed {
		if result.err == nil {
			latencies = append(latencies, result.ms)
		} else if firstError == "" {
			firstError = result.err.Error()
		}
	}
	accepted := len(latencies)
	submissionSeconds := time.Since(started).Seconds()
	var finished, failed int
	var total durations
	var finishSeconds float64
	poll := time.NewTicker(250 * time.Millisecond)
	defer poll.Stop()
	for {
		err = db.QueryRow(ctx, `SELECT count(*) FILTER(WHERE completed_at IS NOT NULL),count(*) FILTER(WHERE status='FAILED'),
   coalesce(avg(duration),0),coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration),0),
   coalesce(percentile_cont(0.99) WITHIN GROUP (ORDER BY duration),0),
   coalesce(extract(epoch from max(completed_at)-min(created_at)),0)
   FROM (SELECT status,created_at,completed_at,extract(epoch from completed_at-created_at)*1000 AS duration
   FROM tasks WHERE user_id::text=ANY($1)) tasks`, owners).Scan(&finished, &failed, &total.Mean, &total.P95, &total.P99, &finishSeconds)
		if err != nil {
			return err
		}
		if finished == accepted {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
		}
	}
	report := map[string]any{"submitted": count, "accepted": accepted, "completed": finished - failed, "failed": failed,
		"users": users, "concurrency": concurrency, "submission_seconds": submissionSeconds, "submission_rate_per_second": float64(accepted) / submissionSeconds,
		"submission_latency": apiLatency(latencies), "end_to_end_latency": total, "end_to_end_seconds": finishSeconds,
		"failure_rate_percent": 100 * float64(count-finished+failed) / float64(count)}
	if finishSeconds > 0 {
		report["completions_per_second"] = float64(finished-failed) / finishSeconds
	}
	if firstError != "" {
		report["first_submission_error"] = firstError
	}
	output := json.NewEncoder(os.Stdout)
	output.SetIndent("", "  ")
	if err = output.Encode(report); err != nil {
		return err
	}
	if accepted != count || failed > 0 {
		return fmt.Errorf("benchmark had unsuccessful tasks")
	}
	return nil
}
func main() {
	count := flag.Int("tasks", 100, "task count")
	concurrency := flag.Int("concurrency", 8, "parallel HTTP requests")
	users := flag.Int("users", 2, "distinct accounts to register")
	url := flag.String("url", "http://localhost:8080", "gateway base URL")
	timeout := flag.Duration("timeout", 10*time.Minute, "overall timeout")
	flag.Parse()
	dsn := os.Getenv("BENCHMARK_DATABASE_URL")
	if *count < 1 || *concurrency < 1 || *users < 1 || *users > 7 || dsn == "" {
		log.Fatal("use positive tasks/concurrency, one to seven users, and set BENCHMARK_DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := run(ctx, *url, dsn, *count, *concurrency, *users); err != nil {
		log.Fatal(err)
	}
}
