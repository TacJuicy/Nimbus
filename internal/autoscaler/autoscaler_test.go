package autoscaler

import "testing"

func TestDecide(t *testing.T) {
	policy := Policy{Min: 1, Max: 6, Slots: 4, TargetBacklog: 4, HighCPU: 80}
	for _, test := range []struct {
		name     string
		replicas int
		workload Snapshot
		want     int
	}{
		{"wake", 0, Snapshot{Pending: 1}, 1},
		{"burst", 2, Snapshot{Pending: 20, Slots: 8, Running: 8}, 6},
		{"spare", 3, Snapshot{Active: 3, Slots: 12, Running: 1}, 2},
		{"busy", 3, Snapshot{Active: 3, Slots: 12, Running: 11}, 3},
		{"minimum", 1, Snapshot{}, 1},
		{"capacity", 2, Snapshot{Pending: 4, Active: 2, Slots: 8}, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got, reason := policy.Decide(test.replicas, test.workload); got != test.want {
				t.Fatalf("got %d (%s); want %d", got, reason, test.want)
			}
		})
	}
	policy.Min = 0
	if got, _ := policy.Decide(0, Snapshot{Pending: 1}); got != 1 {
		t.Fatal("scale-to-zero never wakes")
	}
}
