package executor

import (
	"context"
	"encoding/json"
	"testing"
)

func TestWorkloads(t *testing.T) {
	for _, test := range []struct{ kind, input, want string }{
		{"prime", `{"n":10}`, `{"count":4,"largest":7}`},
		{"fibonacci", `{"n":10}`, `"55"`},
		{"matrix", `{"a":[[1,2]],"b":[[3],[4]]}`, `[[11]]`},
		{"sha256", `{"text":"abc"}`, `"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"`},
		{"json", `{"data":[1,2]}`, `{"bytes":5,"data":[1,2]}`},
	} {
		t.Run(test.kind, func(t *testing.T) {
			got, err := Run(t.Context(), test.kind, json.RawMessage(test.input), func(int) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			body, err := json.Marshal(got)
			if err != nil || string(body) != test.want {
				t.Fatalf("got %s, %v; want %s", body, err, test.want)
			}
		})
	}
}
func TestCancellationAndLimits(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Run(ctx, "simulation", json.RawMessage(`{"seconds":1}`), func(int) error { return nil }); err != context.Canceled {
		t.Fatal(err)
	}
	for _, kind := range []string{"matrix", "resize", "shell", "prime"} {
		if _, err := Parse(kind, json.RawMessage(`{}`)); err == nil {
			t.Fatalf("accepted empty %s", kind)
		}
	}
}
