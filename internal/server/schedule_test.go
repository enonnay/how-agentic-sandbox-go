package server

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

func readyWorkspace(t *testing.T, db *state.Store) string {
	t.Helper()
	w, err := db.NewWorkspace("fixture")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MoveWorkspace(w.ID, "creating", "ready", false); err != nil {
		t.Fatal(err)
	}
	return w.ID
}

func TestQueueBackpressure(t *testing.T) {
	db, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := New(db, nil, Limits{Slots: 1, MaxQueued: 1})
	h := httptest.NewServer(s.Routes())
	defer h.Close()
	w1, w2 := readyWorkspace(t, db), readyWorkspace(t, db)
	input := state.Input{Argv: []string{"one"}}
	submit := func(ws, id string, i state.Input, want int) {
		t.Helper()
		url := h.URL + "/v1/workspaces/" + ws + "/executions"
		code, body := request(t, h.Client(), t.Context(), "POST", url, id, i)
		if code != want {
			t.Fatalf("%s status=%d want=%d: %s", id, code, want, body)
		}
	}
	submit(w1, "active", input, 202)
	claimed, _, err := db.Claim()
	if err != nil {
		t.Fatal(err)
	}
	submit(w1, "waiting", input, 202)
	submit(w1, "waiting", input, 202)
	submit(w1, "waiting", state.Input{Argv: []string{"two"}}, 409)
	submit(w2, "fresh", input, 429)
	claimed.Status = state.Unknown
	if err := db.Finish(claimed); err != nil {
		t.Fatal(err)
	}
	submit(w2, "fresh", input, 202)
	submit(w1, "active", input, 200)
	submit(w1, "waiting", input, 202)
	submit(w1, "another", input, 409)
}

func TestSchedulerSlots(t *testing.T) {
	for _, slots := range []int{1, 2} {
		t.Run(fmt.Sprint(slots), func(t *testing.T) {
			db, err := state.Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			be := &controlled{started: make(chan state.Input, 3), release: make(chan struct{})}
			s := New(db, be, Limits{Slots: slots, MaxQueued: 3})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			workerDone := make(chan struct{})
			running := false
			var released bool
			defer func() {
				cancel()
				if !released {
					close(be.release)
				}
				if running {
					<-workerDone
				}
			}()
			h := httptest.NewServer(s.Routes())
			defer h.Close()
			ids := make([]string, 3)
			for n := range ids {
				ids[n] = readyWorkspace(t, db)
				url := h.URL + "/v1/workspaces/" + ids[n] + "/executions"
				code, body := request(t, h.Client(), ctx, "POST", url, "run", state.Input{Argv: []string{fmt.Sprint(n)}})
				if code != 202 {
					t.Fatalf("%d %s", code, body)
				}
			}
			go func() { s.Work(ctx); close(workerDone) }()
			running = true
			for n := 0; n < slots; n++ {
				select {
				case <-be.started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			for n, ws := range ids {
				r, err := db.Get(ctx, ws, "run")
				want := state.Queued
				if n < slots {
					want = state.Dispatching
				}
				if err != nil || r.Status != want {
					t.Fatalf("task %d: %+v %v", n, r, err)
				}
			}
			close(be.release)
			released = true
			for n := slots; n < len(ids); n++ {
				select {
				case <-be.started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if be.calls.Load() != 3 {
				t.Fatalf("calls=%d", be.calls.Load())
			}
		})
	}
}
