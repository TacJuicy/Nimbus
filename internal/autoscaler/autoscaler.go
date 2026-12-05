package autoscaler

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os/exec"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/scale"
	"nimbus/internal/database"
)

type Target interface {
	Replicas(context.Context) (int, error)
	Scale(context.Context, int) error
}

type Policy struct {
	Min, Max, Slots, TargetBacklog int
	HighCPU                        float64
	Cooldown                       time.Duration
}
type Snapshot struct {
	Pending, Queued, Active, Slots, Running int
	CPU, AverageSeconds                     float64
}

func (p Policy) Decide(current int, s Snapshot) (int, string) {
	if current < p.Min {
		return p.Min, "minimum replicas"
	}
	if current > p.Max {
		return p.Max, "maximum replicas"
	}
	pressure := s.Pending + s.Queued
	if pressure > 0 && s.Slots == 0 && current == 0 {
		return max(1, p.Min), "wake on backlog"
	}
	if pressure >= p.TargetBacklog && (s.Slots-s.Running < pressure || s.CPU >= p.HighCPU) {
		perWorker := max(1, p.TargetBacklog)
		if s.AverageSeconds > 30 {
			perWorker = max(1, perWorker/2)
		}
		return min(p.Max, current+max(1, int(math.Ceil(float64(pressure)/float64(perWorker))))), "queue pressure"
	}
	if current > p.Min && pressure == 0 && s.Running <= max(0, current-1)*p.Slots && s.CPU < p.HighCPU/2 && (s.Active >= current || current == 1 && s.Active == 0) {
		return current - 1, "spare capacity"
	}
	return current, "within thresholds"
}

type Controller struct {
	Store     database.Store
	Target    Target
	Policy    Policy
	idleSince time.Time
}

func (c *Controller) Tick(ctx context.Context) error {
	tx, err := c.Store.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var locked bool
	if err = tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(715522104)").Scan(&locked); err != nil || !locked {
		return err
	}
	var last time.Time
	err = tx.QueryRow(ctx, "SELECT created_at FROM scaling_events ORDER BY id DESC LIMIT 1").Scan(&last)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if time.Since(last) < c.Policy.Cooldown {
		return nil
	}
	current, err := c.Target.Replicas(ctx)
	if err != nil {
		return err
	}
	var s Snapshot
	err = tx.QueryRow(ctx, `SELECT count(*) FILTER(WHERE status IN ('PENDING','RETRYING') AND available_at<=now()),
 count(*) FILTER(WHERE status='QUEUED'),count(*) FILTER(WHERE status='RUNNING'),
 coalesce(avg(extract(epoch from completed_at-started_at)) FILTER(WHERE status='COMPLETED'),0),
 (SELECT count(*) FROM workers WHERE status IN ('IDLE','BUSY')),
 (SELECT coalesce(sum(slots),0) FROM workers WHERE status IN ('IDLE','BUSY')),
 (SELECT coalesce(avg(cpu),0) FROM workers WHERE status IN ('IDLE','BUSY'))
 FROM tasks`).Scan(&s.Pending, &s.Queued, &s.Running, &s.AverageSeconds, &s.Active, &s.Slots, &s.CPU)
	if err != nil {
		return err
	}
	desired, reason := c.Policy.Decide(current, s)
	if desired == current {
		c.idleSince = time.Time{}
		return nil
	}
	if desired < current && reason == "spare capacity" {
		if c.idleSince.IsZero() {
			c.idleSince = time.Now()
			return nil
		}
		if time.Since(c.idleSince) < c.Policy.Cooldown {
			return nil
		}
	} else {
		c.idleSince = time.Time{}
	}
	if err = c.Target.Scale(ctx, desired); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, "INSERT INTO scaling_events(previous_replicas,desired_replicas,reason) VALUES($1,$2,$3)", current, desired, reason); err != nil {
		return err
	}
	if err = database.Enqueue(ctx, tx, "nimbus.events.scaling", map[string]any{"kind": "scaling", "previous_replicas": current, "desired_replicas": desired, "reason": reason}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type kubeTarget struct {
	client          scale.ScalesGetter
	namespace, name string
}

var deployments = schema.GroupResource{Group: "apps", Resource: "deployments"}

type mapper struct{}

func (mapper) ResourceFor(gvr schema.GroupVersionResource) (schema.GroupVersionResource, error) {
	if gvr.GroupResource() != deployments {
		return gvr, fmt.Errorf("unexpected resource %s", gvr)
	}
	return deployments.WithVersion("v1"), nil
}

type scaleKind struct{}

func (scaleKind) ScaleForResource(schema.GroupVersionResource) (schema.GroupVersionKind, error) {
	return schema.GroupVersionKind{Group: "autoscaling", Version: "v1", Kind: "Scale"}, nil
}
func Kubernetes(namespace, name string) (Target, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	client, err := scale.NewForConfig(cfg, mapper{}, dynamic.LegacyAPIPathResolverFunc, scaleKind{})
	if err != nil {
		return nil, err
	}
	return kubeTarget{client, namespace, name}, nil
}
func (k kubeTarget) Replicas(ctx context.Context) (int, error) {
	resource, err := k.client.Scales(k.namespace).Get(ctx, deployments, k.name, metav1.GetOptions{})
	if err != nil {
		return 0, err
	}
	return int(resource.Spec.Replicas), nil
}
func (k kubeTarget) Scale(ctx context.Context, n int) error {
	client := k.client.Scales(k.namespace)
	resource, err := client.Get(ctx, deployments, k.name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	resource.Spec.Replicas = int32(n)
	_, err = client.Update(ctx, deployments, resource, metav1.UpdateOptions{})
	return err
}

type Docker struct{ Directory string }

func (d Docker) run(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
	cmd.Dir = d.Directory
	output, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("compose worker operation: %w: %s", err, output)
	}
	return strings.TrimSpace(string(output)), nil
}
func (d Docker) Replicas(ctx context.Context) (int, error) {
	out, err := d.run(ctx, "ps", "--status", "running", "-q", "worker")
	return len(strings.Fields(out)), err
}
func (d Docker) Scale(ctx context.Context, n int) error {
	_, err := d.run(ctx, "up", "-d", "--no-deps", "--no-recreate", "--scale", fmt.Sprintf("worker=%d", n), "worker")
	return err
}
