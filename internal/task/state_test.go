package task

import "testing"

func TestTransitions(t *testing.T) {
	states := []State{Pending, Queued, Running, Retrying, Completed, Failed, Cancelled}
	allowed := map[State][]State{
		Pending: {Queued, Cancelled}, Queued: {Running, Cancelled},
		Running: {Completed, Failed, Retrying, Cancelled}, Retrying: {Queued, Cancelled}, Failed: {Retrying},
	}
	for _, from := range states {
		for _, to := range states {
			want := false
			for _, candidate := range allowed[from] {
				if candidate == to {
					want = true
				}
			}
			if from.Allows(to) != want {
				t.Errorf("%s -> %s: expected %t", from, to, want)
			}
		}
	}
}
