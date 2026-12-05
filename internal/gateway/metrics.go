package gateway

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"nimbus/internal/database"
)

type collector struct{ store database.Store }
type metric struct {
	name, help string
	kind       prometheus.ValueType
}

var metrics = []metric{
	{"nimbus_tasks_submitted_total", "Persisted submission events.", prometheus.CounterValue},
	{"nimbus_tasks_completed_total", "Persisted completion events.", prometheus.CounterValue},
	{"nimbus_tasks_failed_total", "Persisted terminal failure events.", prometheus.CounterValue},
	{"nimbus_task_retries_total", "Persisted retry events.", prometheus.CounterValue},
	{"nimbus_task_execution_average_seconds", "Mean duration of finished attempts.", prometheus.GaugeValue},
	{"nimbus_queue_depth", "Tasks queued for execution.", prometheus.GaugeValue},
	{"nimbus_pending_tasks", "Ready tasks awaiting scheduling.", prometheus.GaugeValue},
	{"nimbus_active_workers", "Workers accepting tasks.", prometheus.GaugeValue},
	{"nimbus_worker_utilization_ratio", "Fraction of active slots in use.", prometheus.GaugeValue},
	{"nimbus_scaling_events_total", "Recorded scaling operations.", prometheus.CounterValue},
	{"nimbus_worker_cpu_percent", "Mean container CPU utilization.", prometheus.GaugeValue},
	{"nimbus_worker_memory_percent", "Mean container memory utilization.", prometheus.GaugeValue},
}

func (m metric) desc() *prometheus.Desc { return prometheus.NewDesc(m.name, m.help, nil, nil) }
func (c collector) Describe(out chan<- *prometheus.Desc) {
	for _, m := range metrics {
		out <- m.desc()
	}
}
func (c collector) Collect(out chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	values := make([]float64, len(metrics))
	targets := make([]any, len(values))
	for i := range values {
		targets[i] = &values[i]
	}
	err := c.store.DB.QueryRow(ctx, `SELECT
 count(*) FILTER(WHERE kind='submitted'),count(*) FILTER(WHERE kind='COMPLETED'),
 count(*) FILTER(WHERE kind='FAILED'),count(*) FILTER(WHERE kind='RETRYING'),
 (SELECT coalesce(avg(extract(epoch from completed_at-started_at)),0) FROM task_attempts WHERE completed_at IS NOT NULL),
 (SELECT count(*) FROM tasks WHERE status='QUEUED'),
 (SELECT count(*) FROM tasks WHERE status IN ('PENDING','RETRYING') AND available_at<=now()),
 (SELECT count(*) FROM workers WHERE status IN ('IDLE','BUSY')),
 (SELECT coalesce(sum(active)::float8/nullif(sum(slots),0),0) FROM workers WHERE status IN ('IDLE','BUSY')),
 (SELECT count(*) FROM scaling_events),
 (SELECT coalesce(avg(cpu),0) FROM workers WHERE status IN ('IDLE','BUSY')),
 (SELECT coalesce(avg(memory),0) FROM workers WHERE status IN ('IDLE','BUSY'))
 FROM task_events`).Scan(targets...)
	if err != nil {
		slog.Warn("collecting database metrics", "error", err)
		return
	}
	for i, m := range metrics {
		out <- prometheus.MustNewConstMetric(m.desc(), m.kind, values[i])
	}
}
